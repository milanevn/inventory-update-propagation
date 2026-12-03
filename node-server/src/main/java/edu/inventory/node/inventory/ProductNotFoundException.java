package edu.inventory.node.inventory;

/** A query names a product this node does not have (gRPC {@code NOT_FOUND}). */
public class ProductNotFoundException extends RuntimeException {
    public ProductNotFoundException(String productCode) {
        super("Product not found: " + productCode);
    }
}
