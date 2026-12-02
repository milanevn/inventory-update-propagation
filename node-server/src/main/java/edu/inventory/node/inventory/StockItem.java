package edu.inventory.node.inventory;

/** Stock of one product. */
public record StockItem(String productCode, String productName, String unit, long quantity) {
}
