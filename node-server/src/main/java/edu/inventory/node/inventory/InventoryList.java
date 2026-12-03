package edu.inventory.node.inventory;

import java.util.List;

/** All products of this node, ascending {@code product_code}. */
public record InventoryList(NodePosition position, List<StockItem> items) {
}
