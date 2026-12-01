package edu.inventory.node.inventory;

import edu.inventory.domain.EventType;
import edu.inventory.node.inventory.Command.CreateProduct;
import edu.inventory.node.inventory.Command.StockIn;
import edu.inventory.node.inventory.Command.StockOut;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Request format checks before the lock (docs/thiet-ke.md section 5, "Lệnh ghi"); groundwork for T01. */
class CommandTest {

    private static final String ID = "3f2c1a4e-9b7d-4c1e-8a2f-5d6e7f8a9b0c";

    @Test void validCommandsBecomeTypedCommands() {
        UUID id = UUID.fromString(ID);

        assertEquals(new CreateProduct(id, "P-01", "Laptop", "pcs"),
                Command.parse(ID, EventType.CREATE_PRODUCT, "P-01", "Laptop", "pcs", 0));
        assertEquals(new StockIn(id, "P-01", 10), Command.parse(ID, EventType.STOCK_IN, "P-01", "", "", 10));
        assertEquals(new StockOut(id, "P-01", 3), Command.parse(ID, EventType.STOCK_OUT, "P-01", null, null, 3));
    }

    @Test void lengthsCountCodePointsLikePostgresVarchar() {
        String code64 = "📦".repeat(64); // 64 code points, 128 UTF-16 units
        String name200 = "ă".repeat(200);
        String unit32 = "u".repeat(32);

        assertEquals(new CreateProduct(UUID.fromString(ID), code64, name200, unit32),
                Command.parse(ID, EventType.CREATE_PRODUCT, code64, name200, unit32, 0));
    }

    static Stream<Arguments> invalidRequests() {
        return Stream.of(
                Arguments.of("request_id not a UUID", "abc", EventType.STOCK_IN, "P-01", "", "", 1L),
                Arguments.of("request_id empty", "", EventType.STOCK_IN, "P-01", "", "", 1L),
                Arguments.of("request_id short form", "1-1-1-1-1", EventType.STOCK_IN, "P-01", "", "", 1L),
                Arguments.of("request_id without dashes", ID.replace("-", ""), EventType.STOCK_IN, "P-01", "", "", 1L),
                Arguments.of("operation missing", ID, null, "P-01", "", "", 1L),
                Arguments.of("system event POLICY_CHANGE", ID, EventType.POLICY_CHANGE, "P-01", "", "", 1L),
                Arguments.of("system event EPOCH_START", ID, EventType.EPOCH_START, "P-01", "", "", 1L),
                Arguments.of("product_code empty", ID, EventType.STOCK_IN, "", "", "", 1L),
                Arguments.of("product_code blank", ID, EventType.STOCK_OUT, "   ", "", "", 1L),
                Arguments.of("product_name blank", ID, EventType.CREATE_PRODUCT, "P-01", " ", "pcs", 0L),
                Arguments.of("unit missing", ID, EventType.CREATE_PRODUCT, "P-01", "Laptop", "", 0L),
                Arguments.of("quantity zero", ID, EventType.STOCK_IN, "P-01", "", "", 0L),
                Arguments.of("quantity negative", ID, EventType.STOCK_OUT, "P-01", "", "", -5L),
                Arguments.of("product_name on STOCK_IN", ID, EventType.STOCK_IN, "P-01", "Laptop", "", 1L),
                Arguments.of("unit on STOCK_OUT", ID, EventType.STOCK_OUT, "P-01", "", "pcs", 1L),
                Arguments.of("quantity on CREATE_PRODUCT", ID, EventType.CREATE_PRODUCT, "P-01", "Laptop", "pcs", 5L),
                Arguments.of("product_code 65", ID, EventType.STOCK_IN, "P".repeat(65), "", "", 1L),
                Arguments.of("product_name 201", ID, EventType.CREATE_PRODUCT, "P-01", "n".repeat(201), "pcs", 0L),
                Arguments.of("unit 33", ID, EventType.CREATE_PRODUCT, "P-01", "Laptop", "u".repeat(33), 0L),
                Arguments.of("product_code with NUL", ID, EventType.STOCK_IN, "P\u0000", "", "", 1L),
                Arguments.of("product_name with NUL", ID, EventType.CREATE_PRODUCT, "P-01", "Lap\u0000top", "pcs", 0L),
                Arguments.of("unit with NUL", ID, EventType.CREATE_PRODUCT, "P-01", "Laptop", "p\u0000cs", 0L));
    }

    @ParameterizedTest(name = "{0}") @MethodSource("invalidRequests")
    void malformedRequestsAreInvalidArgument(String reason, String requestId, EventType operation, String productCode,
                                             String productName, String unit, long quantity) {
        assertThrows(InvalidRequestException.class,
                () -> Command.parse(requestId, operation, productCode, productName, unit, quantity), reason);
    }
}
