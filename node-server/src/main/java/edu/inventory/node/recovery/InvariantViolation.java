package edu.inventory.node.recovery;

import java.math.BigDecimal;

/** One product whose stored {@code inventory.quantity} violates {@code total_in - total_out >= 0}. */
public record InvariantViolation(String productCode, Long actualQuantity, BigDecimal totalIn, BigDecimal totalOut) {
}
