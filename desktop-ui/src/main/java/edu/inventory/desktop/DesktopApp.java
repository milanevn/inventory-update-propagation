package edu.inventory.desktop;

import edu.inventory.contracts.v1.InventoryItem;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.PolicyType;
import edu.inventory.desktop.ClusterLogic.NodeStatus;
import edu.inventory.desktop.ClusterLogic.PromotePlan;
import edu.inventory.desktop.ClusterService.NodeInventory;
import edu.inventory.desktop.ClusterService.Outcome;
import edu.inventory.desktop.ClusterService.Snapshot;
import javafx.application.Application;
import javafx.application.Platform;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.beans.property.SimpleObjectProperty;
import javafx.beans.property.SimpleStringProperty;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import javafx.geometry.Insets;
import javafx.geometry.Pos;
import javafx.scene.Scene;
import javafx.scene.control.Alert;
import javafx.scene.control.Button;
import javafx.scene.control.ButtonBar;
import javafx.scene.control.ButtonType;
import javafx.scene.control.ComboBox;
import javafx.scene.control.Control;
import javafx.scene.control.Label;
import javafx.scene.control.ScrollPane;
import javafx.scene.control.ListCell;
import javafx.scene.control.Spinner;
import javafx.scene.control.TableCell;
import javafx.scene.control.TableColumn;
import javafx.scene.control.TableView;
import javafx.scene.control.TextArea;
import javafx.scene.layout.BorderPane;
import javafx.scene.layout.ColumnConstraints;
import javafx.scene.layout.GridPane;
import javafx.scene.layout.Region;
import javafx.scene.layout.HBox;
import javafx.scene.layout.Priority;
import javafx.scene.layout.VBox;
import javafx.stage.Screen;
import javafx.stage.Stage;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Desktop window over the same gRPC contract as the CLI. It keeps no state of its own: every {@link #REFRESH_MILLIS}
 * ms it asks each node for {@code GetStatus} and {@code ListInventory} and draws exactly the answers (cards and
 * table). The log lists what the user did with the node's reply, and the replication lines of the node logs
 * ({@link PropagationFeed}) so the delay of S3 and the batches of S4 can be read with their real times.
 */
public final class DesktopApp extends Application {
    private static final long REFRESH_MILLIS = 1500;
    private static final long LOG_POLL_MILLIS = 500;
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final ExecutorService worker = daemon(Executors::newCachedThreadPool, "desktop-worker");
    private final ScheduledExecutorService poller = (ScheduledExecutorService) daemon(
            f -> Executors.newSingleThreadScheduledExecutor(f), "desktop-poller");
    private final ScheduledExecutorService logPoller = (ScheduledExecutorService) daemon(
            f -> Executors.newSingleThreadScheduledExecutor(f), "desktop-log-poller");

    private NodeGateway gateway;
    private ClusterService service;
    private UiConfig config;
    private PropagationFeed feed;
    private boolean logNoticeDone;

    private final Map<String, VBox> cards = new LinkedHashMap<>();
    private final Map<String, Label[]> cardLabels = new LinkedHashMap<>();
    private final Map<String, Label[]> edgeLabels = new LinkedHashMap<>();
    /** Caption + arrow cell in front of each card; placed by {@link #placeCards}. */
    private final Map<String, VBox> edgeBoxes = new LinkedHashMap<>();
    private GridPane flowGrid;
    /** True while renderTable replaces the rows; the selection listener then leaves the code box alone. */
    private boolean rendering;
    private String layoutKey;
    /** Opening stock of each sample product loaded by the "Nạp sản phẩm mẫu" button. */
    private static final long SEED_QUANTITY = 50;

    private final ObservableList<Row> rows = FXCollections.observableArrayList();
    private final TableView<Row> table = new TableView<>(rows);
    private final TextArea log = new TextArea();
    private final Label updated = new Label("Chưa có dữ liệu");
    private final Label policyNow = new Label("");
    private final SimpleBooleanProperty busy = new SimpleBooleanProperty(false);

    private final ComboBox<String> codeBox = new ComboBox<>();
    private final Label productName = new Label();
    private final Spinner<Integer> quantitySpinner = new Spinner<>(1, 1_000_000, 1);
    private final Spinner<Integer> delaySpinner = new Spinner<>(0, 3600, 5);
    private final Spinner<Integer> batchSpinner = new Spinner<>(1, 100, 3);

    /** One product across the nodes; a quantity is null for a node that does not have the product. */
    record Row(String code, String name, Map<String, Long> quantities, Map<String, Boolean> answered,
               Long primaryQuantity) { }

    private static ExecutorService daemon(Function<java.util.concurrent.ThreadFactory, ExecutorService> make, String name) {
        return make.apply(r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void start(Stage stage) {
        Map<String, String> env = System.getenv();
        gateway = new NodeGateway(NodeGateway.tokenFrom(env));
        config = UiConfig.from(env);
        service = new ClusterService(config.nodes(), gateway);

        BorderPane root = new BorderPane();
        root.setPadding(new Insets(16));
        root.setTop(buildCards());
        if (config.nodeMode()) {
            root.setCenter(buildTable());
            root.setBottom(buildLog());
            BorderPane.setMargin(root.getBottom(), new Insets(16, 0, 0, 0));
        } else {
            // Stock table and log on the left, the three action panels stacked on the right.
            VBox left = new VBox(16, buildTable(), buildLog());
            VBox.setVgrow(left.getChildren().get(0), Priority.ALWAYS);
            VBox.setVgrow(left.getChildren().get(1), Priority.ALWAYS);
            HBox.setHgrow(left, Priority.ALWAYS);
            VBox actions = buildActions();
            // On a short screen the three panels scroll instead of being cut off at the bottom of the window.
            ScrollPane right = new ScrollPane(actions);
            right.setFitToWidth(true);
            right.setHbarPolicy(ScrollPane.ScrollBarPolicy.NEVER);
            right.getStyleClass().add("plain-scroll");
            right.setMinWidth(330);
            right.setPrefWidth(345);
            right.setMaxWidth(365);
            root.setCenter(new HBox(16, left, right));
        }

        // The preferred size, shrunk to the free area of the screen (a 1366x768 laptop or a 125 % scaled display).
        javafx.geometry.Rectangle2D free = Screen.getPrimary().getVisualBounds();
        Scene scene = new Scene(root, Math.min(config.nodeMode() ? 760 : 1180, free.getWidth() - 16),
                Math.min(config.nodeMode() ? 580 : 800, free.getHeight() - 40));
        scene.getStylesheets().add(getClass().getResource("/app.css").toExternalForm());
        stage.setTitle(config.nodeMode() ? "Node " + config.localNode() + " — chỉ xem" : "Quản lý kho phân tán");
        stage.setScene(scene);
        stage.show();

        poller.scheduleWithFixedDelay(this::refresh, 0, REFRESH_MILLIS, TimeUnit.MILLISECONDS);
        feed = new PropagationFeed(config.logFiles());
        logPoller.scheduleWithFixedDelay(this::followLogs, 0, LOG_POLL_MILLIS, TimeUnit.MILLISECONDS);
    }

    /** Lines of the node logs that appeared since the last call; runs on its own thread, apart from the gRPC polling. */
    private void followLogs() {
        try {
            List<String> lines = new java.util.ArrayList<>();
            if (!logNoticeDone) {
                logNoticeDone = true;
                feed.poll();
                if (!feed.anyFileExists()) {
                    lines.add("Chưa thấy file log của node trong thư mục " + config.logDir().toAbsolutePath()
                            + ": dòng lan truyền chỉ hiện khi node chạy trên máy này và ghi log vào đó (NODE_LOG_DIR).");
                }
            } else {
                lines.addAll(feed.poll());
            }
            if (!lines.isEmpty()) {
                Platform.runLater(() -> lines.forEach(this::appendLog));
            }
        } catch (RuntimeException e) {
            // A malformed log must never stop the window; the next poll starts again.
        }
    }

    @Override
    public void stop() {
        poller.shutdownNow();
        logPoller.shutdownNow();
        worker.shutdownNow();
        gateway.close();
    }

    // ---- layout ---------------------------------------------------------------------------------------------

    /**
     * Cards drawn as the replication flow of the design: S1 -> S2 at once, S1 -> S3 after the delay, S2 -> S4 in
     * batches. The captions between cards are recomputed from the current primary (see {@link #renderEdges}).
     */
    private Region buildCards() {
        Map<String, VBox> made = new LinkedHashMap<>();
        for (String id : service.nodes().keySet()) {
            Label title = new Label(id);
            title.getStyleClass().add("card-title");
            Label role = new Label("…");
            role.getStyleClass().add("card-role");
            Label position = new Label();
            Label lag = new Label();
            position.getStyleClass().add("card-detail");
            lag.getStyleClass().add("card-detail");
            for (Label l : List.of(role, position, lag)) {
                l.setWrapText(true);
                l.setMinHeight(Region.USE_PREF_SIZE);
            }
            VBox card = new VBox(2, title, role, position, lag);
            VBox.setMargin(role, new Insets(0, 0, 4, 0));
            card.setAlignment(Pos.CENTER_LEFT);
            card.getStyleClass().addAll("card", "card-unknown");
            card.setPadding(new Insets(12, 16, 12, 16));
            card.setMaxWidth(Double.MAX_VALUE);
            card.setMaxHeight(Double.MAX_VALUE);
            cards.put(id, card);
            cardLabels.put(id, new Label[] {role, position, lag});
            made.put(id, card);
        }
        Region area;
        if (made.keySet().containsAll(List.of("S1", "S2", "S3", "S4"))) {
            area = flowLayout(made);
        } else {
            HBox box = new HBox(12);
            made.values().forEach(card -> {
                HBox.setHgrow(card, Priority.ALWAYS);
                box.getChildren().add(card);
            });
            area = box;
        }
        BorderPane.setMargin(area, new Insets(0, 0, 16, 0));
        return area;
    }

    /** S1 on the left, S2 and S3 in the middle, S4 on the right; a caption cell for each incoming stream. */
    private GridPane flowLayout(Map<String, VBox> made) {
        GridPane grid = new GridPane();
        grid.setHgap(8);
        grid.setVgap(12);
        // Never shorter than the cards need (three rows after a promote): the table and the log shrink instead.
        grid.setMinHeight(Region.USE_PREF_SIZE);
        // Card, caption, card, caption, card: the five columns fill the whole width.
        double[] widths = {24, 14, 24, 14, 24};
        for (int i = 0; i < widths.length; i++) {
            ColumnConstraints c = new ColumnConstraints();
            c.setPercentWidth(widths[i]);
            if (i % 2 == 1) {
                c.setMinWidth(92);
                c.setHalignment(javafx.geometry.HPos.CENTER);
            }
            grid.getColumnConstraints().add(c);
        }
        for (String id : made.keySet()) {
            edgeBoxes.put(id, edge(id));
            GridPane.setFillWidth(made.get(id), true);
            GridPane.setFillHeight(made.get(id), true);
        }
        flowGrid = grid;
        placeCards("", Map.of());
        return grid;
    }

    /** Puts the cards where {@link ClusterLogic#cardLayout} says; redone only when the routes change. */
    private void placeCards(String primary, Map<String, String> sources) {
        if (flowGrid == null) {
            return;
        }
        String key = primary + sources;
        if (key.equals(layoutKey)) {
            return;
        }
        layoutKey = key;
        Map<String, ClusterLogic.Cell> cells = ClusterLogic.cardLayout(List.copyOf(cards.keySet()), primary, sources);
        int rows = cells.values().stream().mapToInt(c -> c.row() + 1).max().orElse(1);
        flowGrid.getChildren().clear();
        cells.forEach((id, cell) -> {
            if (cell.column() == 0) {
                flowGrid.add(cards.get(id), 0, 0, 1, Math.max(2, rows));
            } else {
                // Explicit spans: add(node, col, row) keeps the row span of a card that was the primary before.
                flowGrid.add(edgeBoxes.get(id), cell.column() - 1, cell.row(), 1, 1);
                flowGrid.add(cards.get(id), cell.column(), cell.row(), 1, 1);
            }
        });
    }

    /** Caption + arrow for the stream that feeds {@code target}; text is filled in by {@link #renderEdges}. */
    private VBox edge(String target) {
        Label caption = new Label();
        caption.getStyleClass().add("edge-caption");
        caption.setWrapText(true);
        caption.setTextAlignment(javafx.scene.text.TextAlignment.CENTER);
        Label arrow = new Label();
        arrow.getStyleClass().add("edge-arrow");
        // Shaft drawn as a 3px bar (box-drawing glyphs render hairline thin); the label text is the arrow head.
        Region shaft = new Region();
        shaft.getStyleClass().add("edge-shaft");
        shaft.setPrefSize(72, 3);
        shaft.setMaxHeight(3);
        shaft.visibleProperty().bind(arrow.textProperty().isNotEmpty());
        arrow.setGraphic(shaft);
        arrow.setGraphicTextGap(-2);
        edgeLabels.put(target, new Label[] {caption, arrow});
        // No pill frame while there is no stream to show (no primary yet).
        caption.visibleProperty().bind(caption.textProperty().isNotEmpty());
        VBox box = new VBox(4, caption, arrow);
        box.setAlignment(Pos.CENTER);
        return box;
    }

    /**
     * Who feeds whom, per the design (thiet-ke.md section 4): S2 and S3 from the primary, S1 after a promote "ngay"
     * from the primary like any node that comes back. S4's source is fixed for the whole epoch when it starts
     * ({@code EPOCH_START}) and does not change when that source goes down: S4 then waits. GetStatus does not
     * report it, so the window draws only what it knows: S2 in epoch 1 and when S2 itself is the primary; in a
     * later epoch with another primary the source is shown as unknown.
     */
    private void renderEdges(Snapshot snapshot, Optional<NodeStatus> primary) {
        if (edgeLabels.isEmpty()) {
            return;
        }
        String p = primary.map(NodeStatus::nodeId).orElse("");
        boolean s2Alive = snapshot.statuses().stream().anyMatch(s -> s.ok() && s.nodeId().equals("S2"));
        int delay = primary.map(s -> s.reply().getDelaySeconds()).orElse(0);
        int batch = primary.map(s -> s.reply().getBatchSize()).orElse(0);
        boolean firstEpoch = primary.map(s -> s.reply().getEpoch() == 1).orElse(false);
        String s4Source = ClusterLogic.s4Source(p, firstEpoch);
        Map<String, String> sources = new LinkedHashMap<>();
        if (!p.isEmpty()) {
            if (!p.equals("S1")) {
                sources.put("S1", p);
            }
            if (!p.equals("S2")) {
                sources.put("S2", p);
            }
            if (!p.equals("S3")) {
                sources.put("S3", p);
            }
            if (!p.equals("S4") && !s4Source.isEmpty()) {
                sources.put("S4", s4Source);
            }
        }
        placeCards(p, sources);
        for (String id : edgeLabels.keySet()) {
            if (sources.containsKey(id)) {
                String caption = sources.get(id) + " → " + id + "\n" + switch (id) {
                    case "S1", "S2" -> "ngay";
                    case "S3" -> "trễ " + delay + " giây";
                    default -> "lô " + batch + " sự kiện" + ("S4".equals(id) && "S2".equals(sources.get(id))
                            && !s2Alive ? " · S4 chờ S2" : "");
                };
                setEdge(id, caption, true);
            } else if ("S4".equals(id) && !p.isEmpty() && !p.equals("S4")) {
                setEdge(id, "→ S4 lô " + batch + "\nnguồn chưa rõ", false);
            } else {
                setEdge(id, "", false);
            }
        }
    }

    private void setEdge(String target, String caption, boolean arrow) {
        Label[] labels = edgeLabels.get(target);
        labels[0].setText(caption);
        labels[1].setText(arrow && !caption.isEmpty() ? "▶" : "");
    }

    private VBox buildTable() {
        TableColumn<Row, String> codeColumn = text("Mã", 190, Row::code);
        codeColumn.setMinWidth(110);
        TableColumn<Row, String> nameColumn = text("Tên", 220, Row::name);
        nameColumn.setMinWidth(120);
        table.getColumns().add(codeColumn);
        table.getColumns().add(nameColumn);
        for (String id : service.nodes().keySet()) {
            table.getColumns().add(quantityColumn(id));
        }
        table.setPrefHeight(230);
        table.setMinHeight(120);
        table.setColumnResizePolicy(TableView.CONSTRAINED_RESIZE_POLICY_ALL_COLUMNS);
        table.setPlaceholder(new Label(config.nodeMode() ? "Node này chưa có sản phẩm nào."
                : "Chưa có sản phẩm. Chọn mã sản phẩm rồi bấm Nhập kho."));
        table.getSelectionModel().selectedItemProperty().addListener((obs, old, row) -> {
            // Only a selection made by the user fills the code box; renderTable re-selects the same row on every
            // refresh, and that must not overwrite a code the user has typed since.
            if (row != null && !config.nodeMode() && !rendering) {
                codeBox.setValue(row.code());
            }
        });
        Label hint = new Label(config.nodeMode()
                ? "Số liệu đọc từ chính node " + config.localNode() + "."
                : "Ô cam: khác primary, đang chờ nhân bản (S3 chờ hết trễ, S4 chờ đủ lô). Ô xám: node không trả lời.");
        hint.getStyleClass().add("hint");
        updated.getStyleClass().add("hint");
        Label heading = new Label(config.nodeMode() ? "Tồn kho của node " + config.localNode()
                : "Tồn kho trên từng node");
        heading.getStyleClass().add("section");
        Region gap = new Region();
        HBox.setHgrow(gap, Priority.ALWAYS);
        hint.setWrapText(true);
        hint.setMinWidth(0);
        HBox.setHgrow(hint, Priority.SOMETIMES);
        updated.setMinWidth(Region.USE_PREF_SIZE);
        VBox box = new VBox(8, heading, table, new HBox(16, hint, gap, updated));
        VBox.setVgrow(table, Priority.ALWAYS);
        return box;
    }

    private TableColumn<Row, String> text(String title, double width, Function<Row, String> getter) {
        TableColumn<Row, String> column = new TableColumn<>(title);
        column.setPrefWidth(width);
        column.setCellValueFactory(cell -> new SimpleStringProperty(getter.apply(cell.getValue())));
        return column;
    }

    private TableColumn<Row, Row> quantityColumn(String nodeId) {
        TableColumn<Row, Row> column = new TableColumn<>(nodeId);
        column.getStyleClass().add("num-col"); // right-aligned header over right-aligned numbers
        column.setMinWidth(64);
        column.setPrefWidth(80);
        column.setMaxWidth(110);
        column.setCellValueFactory(cell -> new SimpleObjectProperty<>(cell.getValue()));
        column.setCellFactory(c -> new TableCell<>() {
            {
                getStyleClass().add("num-col");
            }

            @Override
            protected void updateItem(Row row, boolean empty) {
                super.updateItem(row, empty);
                getStyleClass().removeAll("cell-stale", "cell-down");
                setAlignment(Pos.CENTER_RIGHT);
                if (empty || row == null) {
                    setText(null);
                    return;
                }
                if (!Boolean.TRUE.equals(row.answered().get(nodeId))) {
                    setText("không rõ");
                    getStyleClass().add("cell-down");
                    return;
                }
                Long quantity = row.quantities().get(nodeId);
                setText(quantity == null ? "—" : Long.toString(quantity));
                if (row.primaryQuantity() != null && !row.primaryQuantity().equals(quantity)) {
                    getStyleClass().add("cell-stale");
                }
            }
        });
        return column;
    }

    /** Three stacked panels, each with aligned label/field rows: stock, replication policy, incident. */
    private VBox buildActions() {
        codeBox.setEditable(true);
        codeBox.setPromptText("Chọn hoặc gõ mã");
        codeBox.getItems().setAll(ProductCatalog.DOMAINS.stream().flatMap(d -> d.products().stream())
                .map(ProductCatalog.Product::code).toList());
        // The list shows "code - name (unit)"; the editor still holds just the code that gets sent.
        codeBox.setCellFactory(list -> new ListCell<>() {
            @Override
            protected void updateItem(String code, boolean empty) {
                super.updateItem(code, empty);
                setText(empty || code == null ? null : ProductCatalog.find(code)
                        .map(p -> p.code() + " — " + p.name()).orElse(code));
            }
        });
        productName.getStyleClass().add("hint");
        productName.setText(nameOf(""));
        codeBox.getEditor().textProperty().addListener((obs, old, text) -> productName.setText(nameOf(text)));
        quantitySpinner.setEditable(true);
        delaySpinner.setEditable(true);
        batchSpinner.setEditable(true);
        for (Control c : List.of(codeBox, quantitySpinner, delaySpinner, batchSpinner)) {
            c.setMaxWidth(Double.MAX_VALUE);
        }

        Button in = new Button("Nhập kho");
        in.getStyleClass().add("primary");
        Button out = new Button("Xuất kho");
        Button seed = new Button("Nạp sản phẩm mẫu (mỗi loại " + SEED_QUANTITY + ")");
        Button setDelay = new Button("Đặt");
        Button setBatch = new Button("Đặt");
        Button promote = new Button("Promote…");
        promote.getStyleClass().add("danger");
        for (Button b : List.of(in, out, seed, setDelay, setBatch, promote)) {
            b.setMaxWidth(Double.MAX_VALUE);
            b.setMinWidth(Region.USE_PREF_SIZE); // never cut a label to "…"
            b.disableProperty().bind(busy);
        }
        in.setOnAction(e -> stock(true));
        out.setOnAction(e -> stock(false));
        seed.setOnAction(e -> seedCatalog());
        setDelay.setOnAction(e -> {
            delaySpinner.increment(0); // commit a value typed in the editor but not yet confirmed
            int seconds = delaySpinner.getValue();
            run("Đặt trễ S3 = " + seconds + " giây", () -> service.setPolicy(PolicyType.DELAY_SECONDS, seconds));
        });
        setBatch.setOnAction(e -> {
            batchSpinner.increment(0);
            int size = batchSpinner.getValue();
            run("Đặt lô S4 = " + size + " sự kiện", () -> service.setPolicy(PolicyType.BATCH_SIZE, size));
        });
        promote.setOnAction(e -> promote());

        GridPane stockGrid = grid();
        stockGrid.addRow(0, new Label("Mã sản phẩm"), codeBox);
        stockGrid.addRow(1, new Label("Tên"), productName);
        stockGrid.addRow(2, new Label("Số lượng"), quantitySpinner);
        HBox inOut = new HBox(8, in, out);
        HBox.setHgrow(in, Priority.ALWAYS);
        HBox.setHgrow(out, Priority.ALWAYS);
        stockGrid.add(inOut, 0, 3, 2, 1);
        stockGrid.add(seed, 0, 4, 2, 1);

        GridPane policyGrid = grid();
        policyGrid.addRow(0, new Label("Trễ S3 (giây)"), delaySpinner, setDelay);
        policyGrid.addRow(1, new Label("Lô S4 (sự kiện)"), batchSpinner, setBatch);
        policyNow.getStyleClass().add("hint");
        policyNow.setWrapText(true);
        policyGrid.add(policyNow, 0, 2, 3, 1);

        Label promoteHint = new Label("Chỉ dùng khi primary đã sập. Có hộp xác nhận trước khi chạy.");
        promoteHint.getStyleClass().add("hint");
        promoteHint.setWrapText(true);

        // "Sự cố" right under the stock panel: Promote stays visible without scrolling at the default size and
        // on a 1366x768 laptop; the policy panel, used less during a failure demo, goes last.
        VBox panels = new VBox(10,
                panel("Nhập / xuất kho", stockGrid),
                panel("Sự cố", promote, promoteHint),
                panel("Chính sách nhân bản", policyGrid));
        panels.setAlignment(Pos.TOP_LEFT);
        return panels;
    }

    private static GridPane grid() {
        GridPane grid = new GridPane();
        grid.setHgap(8);
        grid.setVgap(8);
        ColumnConstraints label = new ColumnConstraints();
        label.setMinWidth(Region.USE_PREF_SIZE);
        ColumnConstraints field = new ColumnConstraints();
        field.setHgrow(Priority.ALWAYS);
        grid.getColumnConstraints().addAll(label, field);
        return grid;
    }

    private static VBox panel(String title, javafx.scene.Node... content) {
        Label heading = new Label(title);
        heading.getStyleClass().add("panel-title");
        VBox box = new VBox(10, heading);
        box.getChildren().addAll(content);
        box.getStyleClass().add("panel");
        box.setPadding(new Insets(14));
        return box;
    }

    private VBox buildLog() {
        log.setEditable(false);
        log.setPromptText(config.nodeMode()
                ? "Mỗi lần node " + config.localNode() + " nhận sự kiện, một dòng sẽ hiện ở đây."
                : "Thao tác của bạn và các lần S2, S3, S4 nhận sự kiện sẽ hiện ở đây.");
        log.setPrefRowCount(config.nodeMode() ? 6 : 7);
        log.setMinHeight(70);
        log.setWrapText(true);
        log.setMaxHeight(Double.MAX_VALUE);
        VBox.setVgrow(log, Priority.ALWAYS);
        Label heading = new Label(config.nodeMode() ? "Nhật ký của node " + config.localNode()
                : "Nhật ký thao tác và lan truyền");
        heading.getStyleClass().add("section");
        VBox box = new VBox(8, heading, log);
        return box;
    }

    // ---- actions --------------------------------------------------------------------------------------------

    /** Name for a code: the node's own answer if the product exists, else the catalog, else empty. */
    private String nameOf(String text) {
        String code = text == null ? "" : text.trim();
        return rows.stream().filter(r -> r.code().equals(code) && !r.name().isEmpty()).map(Row::name).findFirst()
                .or(() -> ProductCatalog.find(code).map(ProductCatalog.Product::name))
                .orElse(code.isEmpty() ? "—" : "Mã chưa có trong danh mục");
    }

    private void stock(boolean in) {
        String code = codeBox.getEditor().getText() == null ? "" : codeBox.getEditor().getText().trim();
        if (code.isEmpty()) {
            log("Thiếu mã sản phẩm, chưa gửi gì.");
            return;
        }
        quantitySpinner.increment(0); // commit a value typed in the editor but not yet confirmed
        long quantity = quantitySpinner.getValue();
        String title = (in ? "Nhập kho " : "Xuất kho ") + code + " x" + quantity;
        boolean known = rows.stream().anyMatch(r -> r.code().equals(code));
        Optional<ProductCatalog.Product> product = ProductCatalog.find(code);
        if (in && !known && product.isPresent()) {
            // The server rejects stock-in of an unknown product (NOT_FOUND): create it from the catalog first.
            ProductCatalog.Product p = product.get();
            run(title + " (tạo sản phẩm ở lần nhập đầu)", () -> {
                Outcome created = service.createProduct(p.code(), p.name(), p.unit());
                return created.ok() ? service.stock(true, code, quantity) : created;
            });
            return;
        }
        run(title, () -> service.stock(in, code, quantity));
    }

    /**
     * Creates every catalog product the cluster does not have yet and stocks it in once. Goes through the
     * primary like any other command (each step gets a seq and is replicated), so the data is real, not
     * written to a database directly. Products that already exist are skipped, so a second click adds nothing.
     */
    private void seedCatalog() {
        Set<String> known = rows.stream().map(Row::code).collect(Collectors.toSet());
        List<ProductCatalog.Product> missing = ProductCatalog.DOMAINS.stream().flatMap(d -> d.products().stream())
                .filter(p -> !known.contains(p.code())).toList();
        if (missing.isEmpty()) {
            log("Các sản phẩm mẫu đã có trong cụm, không nạp thêm.");
            return;
        }
        run("Nạp " + missing.size() + " sản phẩm mẫu, mỗi loại " + SEED_QUANTITY, () -> {
            int loaded = 0;
            for (ProductCatalog.Product p : missing) {
                Outcome created = service.createProduct(p.code(), p.name(), p.unit());
                if (!created.ok()) {
                    return new Outcome(false, "Tạo " + p.code() + " thất bại: " + created.message());
                }
                if (created.alreadyExisted()) {
                    continue; // created elsewhere since the last refresh: it is not a missing product any more
                }
                Outcome stocked = service.stock(true, p.code(), SEED_QUANTITY);
                if (!stocked.ok()) {
                    return new Outcome(false, "Nhập " + p.code() + " thất bại: " + stocked.message());
                }
                loaded++;
            }
            int skipped = missing.size() - loaded;
            return new Outcome(true, "Đã nạp " + loaded + " sản phẩm mẫu (" + loaded * 2 + " sự kiện)"
                    + (skipped == 0 ? "." : "; " + skipped + " sản phẩm đã có sẵn nên bỏ qua."));
        });
    }

    private interface Task {
        Outcome run() throws InterruptedException;
    }

    private void run(String title, Task task) {
        busy.set(true);
        log(title + "…");
        worker.submit(() -> {
            Outcome outcome;
            try {
                outcome = task.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                outcome = new Outcome(false, "Bị ngắt.");
            } catch (RuntimeException e) {
                outcome = new Outcome(false, "Lỗi: " + e.getMessage());
            }
            finish(outcome);
        });
    }

    private void finish(Outcome outcome) {
        Platform.runLater(() -> {
            log((outcome.ok() ? "✔ " : "✘ ") + outcome.message());
            busy.set(false);
        });
        refresh();
    }

    private void promote() {
        busy.set(true);
        log("Kiểm tra cụm để promote…");
        worker.submit(() -> {
            try {
                PromotePlan plan = service.planPromote();
                Platform.runLater(() -> confirmPromote(plan));
            } catch (RuntimeException e) {
                finish(new Outcome(false, "Lỗi: " + e.getMessage()));
            }
        });
    }

    private void confirmPromote(PromotePlan plan) {
        switch (plan) {
            case PromotePlan.Refused refused -> {
                log("✘ Promote bị từ chối: " + refused.reason());
                busy.set(false);
            }
            case PromotePlan.Candidate candidate -> {
                ButtonType confirm = new ButtonType("Promote " + candidate.node().nodeId(), ButtonBar.ButtonData.OK_DONE);
                ButtonType cancel = new ButtonType("Hủy", ButtonBar.ButtonData.CANCEL_CLOSE);
                Alert alert = new Alert(Alert.AlertType.CONFIRMATION, candidate.reason(), confirm, cancel);
                alert.setTitle("Xác nhận promote");
                alert.setHeaderText("Promote " + candidate.node().nodeId() + " lên làm primary?");
                alert.getDialogPane().setPrefWidth(520);
                Optional<ButtonType> answer = alert.showAndWait();
                if (answer.isPresent() && answer.get() == confirm) {
                    log("Promote " + candidate.node().nodeId() + "…");
                    worker.submit(() -> finish(service.promote(candidate.node())));
                } else {
                    log("Đã hủy promote.");
                    busy.set(false);
                }
            }
        }
    }

    // ---- refresh: draw what the nodes answered ---------------------------------------------------------------

    private void refresh() {
        try {
            Snapshot snapshot = service.snapshot();
            Platform.runLater(() -> render(snapshot));
        } catch (RuntimeException e) {
            Platform.runLater(() -> updated.setText("Lỗi đọc cụm: " + e.getMessage()));
        }
    }

    private void render(Snapshot snapshot) {
        Optional<NodeStatus> primary = ClusterLogic.primaryOf(snapshot.statuses());
        renderPolicy(snapshot, primary);
        renderEdges(snapshot, primary);
        for (NodeStatus status : snapshot.statuses()) {
            renderCard(status, primary);
        }
        renderTable(snapshot, primary);
        updated.setText("Cập nhật lúc " + LocalTime.now().format(TIME)
                + (primary.isPresent() || config.nodeMode() ? "" : " — chưa xác định được primary"));
    }

    /** The gRPC error of a node that did not answer, in words for the audience of a demo. */
    static String reason(String error) {
        if (error == null) {
            return "";
        }
        if (error.startsWith("UNAVAILABLE")) {
            return "không kết nối được: node đã tắt hoặc mất mạng";
        }
        if (error.startsWith("DEADLINE_EXCEEDED")) {
            return "quá thời gian chờ trả lời";
        }
        if (error.startsWith("UNAUTHENTICATED")) {
            return "bị từ chối: CLUSTER_TOKEN không khớp";
        }
        return error;
    }

    private void renderCard(NodeStatus status, Optional<NodeStatus> primary) {
        VBox card = cards.get(status.nodeId());
        Label[] labels = cardLabels.get(status.nodeId());
        card.getStyleClass().removeAll("card-primary", "card-replica", "card-warn", "card-down", "card-unknown");
        if (!status.ok()) {
            card.getStyleClass().add("card-down");
            labels[0].setText("KHÔNG TRẢ LỜI");
            labels[1].setText(status.target());
            labels[2].setText(reason(status.error()));
            return;
        }
        NodeStatusReply reply = status.reply();
        boolean isPrimary = "PRIMARY".equals(reply.getRole());
        card.getStyleClass().add(!"READY".equals(reply.getStatus()) ? "card-warn"
                : isPrimary ? "card-primary" : "card-replica");
        labels[0].setText(reply.getRole() + " · " + reply.getStatus());
        labels[1].setText("epoch " + reply.getEpoch() + " · seq " + reply.getLastAppliedSeq());
        Optional<Long> lag = ClusterLogic.lag(status, primary);
        labels[2].setText(isPrimary ? "nhận lệnh ghi"
                : lag.map(l -> l == 0 ? "bằng primary" : waiting(status.nodeId(), l, primary)).orElse("chỉ đọc"));
    }

    /**
     * Say what a replica that has not caught up with the primary is waiting for: S3 its delay, S4 a full batch. The
     * lag is the difference of {@code last_applied_seq}, so it can also count system events (a policy change) that a
     * batch does not count; the text says "chưa nhận", never "x trên n".
     */
    private static String waiting(String nodeId, long lag, Optional<NodeStatus> primary) {
        return switch (nodeId) {
            case "S3" -> "chưa nhận " + lag + " sự kiện"
                    + primary.map(p -> " · S3 nhận sau " + p.reply().getDelaySeconds() + " giây").orElse("");
            case "S4" -> {
                // The lag counts every event, also POLICY_CHANGE and EPOCH_START that ride along with a batch but
                // do not count toward n (thiet-ke.md section 4), so it cannot tell whether a batch is full yet.
                int batch = primary.map(p -> p.reply().getBatchSize()).orElse(0);
                yield "chưa nhận " + lag + " sự kiện"
                        + (batch > 0 ? " · lô gửi khi đủ " + batch + " sự kiện nghiệp vụ" : "");
            }
            default -> "chưa nhận " + lag + " sự kiện";
        };
    }

    /** The policy in effect is what the primary reports (it issues policy events); else any node that answers. */
    private void renderPolicy(Snapshot snapshot, Optional<NodeStatus> primary) {
        if (config.nodeMode()) {
            return;
        }
        Optional<NodeStatus> source = primary.isPresent() ? primary
                : snapshot.statuses().stream().filter(NodeStatus::ok).findFirst();
        String text = source.map(s -> "Đang áp dụng (theo " + s.nodeId() + "): trễ S3 " + s.reply().getDelaySeconds()
                + " giây, lô S4 " + s.reply().getBatchSize() + " sự kiện").orElse("Chưa đọc được từ node nào");
        policyNow.setText(text);
        source.ifPresent(s -> {
            if (!delaySpinner.getEditor().isFocused()) {
                delaySpinner.getValueFactory().setValue(s.reply().getDelaySeconds());
            }
            if (!batchSpinner.getEditor().isFocused()) {
                batchSpinner.getValueFactory().setValue(s.reply().getBatchSize());
            }
        });
    }

    private void renderTable(Snapshot snapshot, Optional<NodeStatus> primary) {
        Map<String, NodeInventory> inventories = snapshot.inventories();
        NodeInventory primaryInventory = primary.map(p -> inventories.get(p.nodeId())).orElse(null);
        List<Row> fresh = ClusterService.productCodes(inventories).stream().map(code -> {
            Map<String, Long> quantities = new LinkedHashMap<>();
            Map<String, Boolean> answered = new LinkedHashMap<>();
            String name = "";
            for (var entry : inventories.entrySet()) {
                answered.put(entry.getKey(), entry.getValue().reply() != null);
                quantities.put(entry.getKey(), ClusterService.quantity(entry.getValue(), code).orElse(null));
                if (entry.getValue().reply() != null && name.isEmpty()) {
                    for (InventoryItem item : entry.getValue().reply().getItemsList()) {
                        if (item.getProductCode().equals(code)) {
                            name = item.getProductName();
                        }
                    }
                }
            }
            Long primaryQuantity = primaryInventory == null ? null : ClusterService.quantity(primaryInventory, code).orElse(null);
            return new Row(code, name, quantities, answered, primaryQuantity);
        }).toList();
        Row selected = table.getSelectionModel().getSelectedItem();
        rendering = true;
        try {
            rows.setAll(fresh);
            if (selected != null) {
                fresh.stream().filter(r -> r.code().equals(selected.code())).findFirst()
                        .ifPresent(r -> table.getSelectionModel().select(r));
            }
        } finally {
            rendering = false;
        }
        table.refresh();
    }

    private void log(String message) {
        appendLog(LocalTime.now().format(TIME) + "  " + message);
    }

    /** Appends one line on the JavaFX thread and drops the oldest lines past {@link LogText#MAX_CHARS}. */
    private void appendLog(String line) {
        log.appendText(line + System.lineSeparator());
        int drop = LogText.excess(log.getText(), LogText.MAX_CHARS);
        if (drop > 0) {
            log.deleteText(0, drop);
        }
    }
}
