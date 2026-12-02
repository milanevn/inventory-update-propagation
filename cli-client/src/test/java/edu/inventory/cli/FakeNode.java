package edu.inventory.cli;

import edu.inventory.contracts.v1.CommandReply;
import edu.inventory.contracts.v1.CommandRequest;
import edu.inventory.contracts.v1.InventoryItem;
import edu.inventory.contracts.v1.InventoryQuery;
import edu.inventory.contracts.v1.InventoryReply;
import edu.inventory.contracts.v1.InventoryServiceGrpc;
import edu.inventory.contracts.v1.ListInventoryReply;
import edu.inventory.contracts.v1.ListInventoryRequest;
import edu.inventory.contracts.v1.NodeServiceGrpc;
import edu.inventory.contracts.v1.NodeStatusReply;
import edu.inventory.contracts.v1.NodeStatusRequest;
import edu.inventory.contracts.v1.PolicyUpdateReply;
import edu.inventory.contracts.v1.PolicyUpdateRequest;
import edu.inventory.contracts.v1.PromoteReply;
import edu.inventory.contracts.v1.PromoteRequest;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/** A node answering on a free local port with canned replies; records every request it receives. */
final class FakeNode implements AutoCloseable {
    volatile NodeStatusReply status;
    final List<CommandRequest> commands = new CopyOnWriteArrayList<>();
    final List<PolicyUpdateRequest> policyUpdates = new CopyOnWriteArrayList<>();
    final List<PromoteRequest> promotes = new CopyOnWriteArrayList<>();
    final List<String> inventoryQueries = new CopyOnWriteArrayList<>();
    /** Errors returned by the next write RPCs (ExecuteCommand, UpdatePolicy), one per call. */
    final Queue<Status> writeFailures = new ConcurrentLinkedQueue<>();
    private final Server server;

    FakeNode(String nodeId, String role, long epoch, long appliedSeq, String nodeStatus) throws IOException {
        status = NodeStatusReply.newBuilder().setNodeId(nodeId).setRole(role).setEpoch(epoch)
                .setLastIssuedSeq("PRIMARY".equals(role) ? appliedSeq : 0).setLastAppliedSeq(appliedSeq)
                .setStatus(nodeStatus).build();
        server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(new Node())
                .addService(new Inventory())
                .build()
                .start();
    }

    String target() {
        return "localhost:" + server.getPort();
    }

    @Override
    public void close() throws InterruptedException {
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    private boolean failNextWrite(StreamObserver<?> observer) {
        Status failure = writeFailures.poll();
        if (failure == null) {
            return false;
        }
        observer.onError(failure.asRuntimeException());
        return true;
    }

    private final class Node extends NodeServiceGrpc.NodeServiceImplBase {
        @Override
        public void getStatus(NodeStatusRequest request, StreamObserver<NodeStatusReply> observer) {
            observer.onNext(status);
            observer.onCompleted();
        }

        @Override
        public void updatePolicy(PolicyUpdateRequest request, StreamObserver<PolicyUpdateReply> observer) {
            policyUpdates.add(request);
            if (failNextWrite(observer)) {
                return;
            }
            observer.onNext(PolicyUpdateReply.newBuilder().setAccepted(true)
                    .setConfigurationVersion(policyUpdates.size()).build());
            observer.onCompleted();
        }

        @Override
        public void promote(PromoteRequest request, StreamObserver<PromoteReply> observer) {
            promotes.add(request);
            long newEpoch = status.getEpoch() + 1;
            long startSeq = status.getLastAppliedSeq() + 1;
            status = status.toBuilder().setRole("PRIMARY").setEpoch(newEpoch)
                    .setLastIssuedSeq(startSeq).setLastAppliedSeq(startSeq).build();
            observer.onNext(PromoteReply.newBuilder().setNodeId(status.getNodeId()).setNewEpoch(newEpoch)
                    .setStartSeq(startSeq).setS4SourceNodeId("S2").build());
            observer.onCompleted();
        }
    }

    private final class Inventory extends InventoryServiceGrpc.InventoryServiceImplBase {
        @Override
        public void executeCommand(CommandRequest request, StreamObserver<CommandReply> observer) {
            commands.add(request);
            if (failNextWrite(observer)) {
                return;
            }
            observer.onNext(CommandReply.newBuilder().setCommitted(true).setEventId("event-" + commands.size())
                    .setEpoch(status.getEpoch()).setSeq(commands.size()).build());
            observer.onCompleted();
        }

        @Override
        public void getInventory(InventoryQuery request, StreamObserver<InventoryReply> observer) {
            inventoryQueries.add(request.getProductCode());
            observer.onNext(InventoryReply.newBuilder().setProductCode(request.getProductCode())
                    .setProductName("Pen").setUnit("box").setQuantity(7)
                    .setNodeId(status.getNodeId()).setEpoch(status.getEpoch())
                    .setLastAppliedSeq(status.getLastAppliedSeq()).build());
            observer.onCompleted();
        }

        @Override
        public void listInventory(ListInventoryRequest request, StreamObserver<ListInventoryReply> observer) {
            inventoryQueries.add("*");
            observer.onNext(ListInventoryReply.newBuilder()
                    .addItems(InventoryItem.newBuilder().setProductCode("P-01").setProductName("Pen")
                            .setUnit("box").setQuantity(7))
                    .addItems(InventoryItem.newBuilder().setProductCode("P-02").setProductName("Ink")
                            .setUnit("bottle").setQuantity(0))
                    .setNodeId(status.getNodeId()).setEpoch(status.getEpoch())
                    .setLastAppliedSeq(status.getLastAppliedSeq()).build());
            observer.onCompleted();
        }
    }
}
