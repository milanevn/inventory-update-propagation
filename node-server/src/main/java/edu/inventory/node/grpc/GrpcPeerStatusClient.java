package edu.inventory.node.grpc;

import edu.inventory.node.recovery.PeerStatusClient;
import edu.inventory.node.replication.PeerNodeStatus;
import edu.inventory.node.replication.PeerStatusProbe;
import edu.inventory.node.replication.ReplicationTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Optional;

/** Adapter from {@link PeerStatusProbe} to {@link PeerStatusClient} for {@code PromoteService}. */
@Component
public class GrpcPeerStatusClient implements PeerStatusClient {
    private static final Logger log = LoggerFactory.getLogger(GrpcPeerStatusClient.class);

    private final PeerStatusProbe statusProbe;

    public GrpcPeerStatusClient(PeerStatusProbe statusProbe) {
        this.statusProbe = statusProbe;
    }

    @Override
    public Optional<PeerStatus> fetchStatus(String nodeId) {
        try {
            PeerNodeStatus status = statusProbe.getStatus(nodeId);
            return Optional.of(new PeerStatus(
                    status.nodeId(), status.role(), status.epoch(),
                    status.lastIssuedSeq(), status.lastAppliedSeq(), status.status()));
        } catch (ReplicationTransportException | IllegalArgumentException e) {
            log.debug("Peer {} GetStatus unavailable: {}", nodeId, e.getMessage());
            return Optional.empty();
        }
    }
}
