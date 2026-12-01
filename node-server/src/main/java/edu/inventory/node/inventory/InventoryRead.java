package edu.inventory.node.inventory;

import java.util.Optional;

/** One product looked up on this node; {@code item} is empty if the product does not exist here. */
public record InventoryRead(NodePosition position, Optional<StockItem> item) {
}
