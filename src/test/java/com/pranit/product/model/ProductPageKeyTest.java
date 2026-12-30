package com.pranit.product.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

class ProductPageKeyTest {

    @Test
    void normalizesEquivalentQueriesToSameCacheKey() {
        ProductPageKey a = ProductPageKey.builder()
                .page(0)
                .size(20)
                .keyword("  Phone  ")
                .category("Smartphones")
                .minPrice(new BigDecimal("100.00"))
                .maxPrice(new BigDecimal("500.0"))
                .sortBy("pricePerPiece")
                .sortDirection("DESC")
                .build();

        ProductPageKey b = ProductPageKey.builder()
                .page(0)
                .size(20)
                .keyword("phone")
                .category("  smartphones ")
                .minPrice(new BigDecimal("100"))
                .maxPrice(new BigDecimal("500"))
                .sortBy("pricePerPiece")
                .sortDirection("desc")
                .build();

        assertThat(a.asCacheKey()).isEqualTo(b.asCacheKey());
    }

    @Test
    void defaultsBlankSortFieldsAndHandlesNulls() {
        ProductPageKey key = ProductPageKey.builder()
                .page(0)
                .size(10)
                .keyword("   ")
                .category(null)
                .sortBy("")
                .sortDirection("invalid")
                .build();

        assertThat(key.keyword()).isNull();
        assertThat(key.category()).isNull();
        assertThat(key.sortBy()).isEqualTo("productName");
        assertThat(key.sortDirection()).isEqualTo("asc");
        assertThat(key.asCacheKey()).isEqualTo("p=0&s=10&k=&c=&min=&max=&by=productName&dir=asc");
    }
}
