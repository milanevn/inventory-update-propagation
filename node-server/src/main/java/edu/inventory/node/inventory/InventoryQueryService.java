package edu.inventory.node.inventory;

import edu.inventory.node.core.NodeUnavailableException;
import org.springframework.stereotype.Service;

/**
 * Stock queries, served by every node in any role (FR-07). Data may lag behind the primary; the reply
 * carries the position it was read at. Nodes that are {@code QUARANTINED} or {@code RESTORING} do not
 * answer, since their data is being rebuilt or is known to be wrong.
 */
@Service
public class InventoryQueryService {

    private final InventoryRepository repository;

    public InventoryQueryService(InventoryRepository repository) {
        this.repository = repository;
    }

    /**
     * @return the stock of the product; {@link InventoryRead#item()} is always present
     * @throws InvalidRequestException if the product code is malformed (empty, too long, contains U+0000)
     * @throws NodeUnavailableException if the node is not {@code READY}
     * @throws ProductNotFoundException if the product does not exist on this node
     */
    public InventoryRead getInventory(String productCode) {
        RequestText.required(productCode, "product_code", Command.MAX_PRODUCT_CODE);
        InventoryRead read = repository.findInventory(productCode);
        NodeUnavailableException.requireReady(read.position().status());
        if (read.item().isEmpty()) throw new ProductNotFoundException(productCode);
        return read;
    }

    /** @throws NodeUnavailableException if the node is not {@code READY} */
    public InventoryList listInventory() {
        InventoryList list = repository.listInventory();
        NodeUnavailableException.requireReady(list.position().status());
        return list;
    }
}
