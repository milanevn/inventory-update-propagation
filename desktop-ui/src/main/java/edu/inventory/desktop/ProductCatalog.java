package edu.inventory.desktop;

import java.util.List;
import java.util.Optional;

/** Danh mục mẫu theo lĩnh vực để chọn khi tạo sản phẩm (không phải dữ liệu của cụm). */
final class ProductCatalog {

    record Product(String code, String name, String unit) {
        @Override
        public String toString() {
            return name + " (" + code + ")";
        }
    }

    record Domain(String name, List<Product> products) {
        @Override
        public String toString() {
            return name;
        }
    }

    static final List<Domain> DOMAINS = List.of(
            new Domain("Văn phòng phẩm", List.of(
                    new Product("VPP-001", "Bút bi xanh", "cây"),
                    new Product("VPP-002", "Vở kẻ ngang 200 trang", "quyển"),
                    new Product("VPP-003", "Giấy A4 70gsm", "ream"),
                    new Product("VPP-004", "Kẹp giấy", "hộp"),
                    new Product("VPP-005", "Bút highlight", "cây"),
                    new Product("VPP-006", "Băng keo trong", "cuộn"))));

    private ProductCatalog() {
    }

    static Optional<Domain> domainOf(String code) {
        return DOMAINS.stream().filter(d -> d.products().stream().anyMatch(p -> p.code().equals(code))).findFirst();
    }

    static Optional<Product> find(String code) {
        return DOMAINS.stream().flatMap(d -> d.products().stream()).filter(p -> p.code().equals(code)).findFirst();
    }
}
