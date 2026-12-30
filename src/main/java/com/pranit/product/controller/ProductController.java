package com.pranit.product.controller;

import com.pranit.product.aop.annotation.RateLimit;
import com.pranit.product.dto.ProductRequest;
import com.pranit.product.dto.ProductResponse;
import com.pranit.product.service.ProductService;
import com.pranit.product.wrapper.ApiResponse;
import com.pranit.product.wrapper.PageResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/products")
@RequiredArgsConstructor
@Validated
public class ProductController {

    private final ProductService service;

    @GetMapping
    public ResponseEntity<ApiResponse<PageResponse<ProductResponse>>> fetchAllProducts(
            @RequestParam(name = "page", defaultValue = "0") @Min(0) int page,
            @RequestParam(name = "size", defaultValue = "5") @Min(1) @Max(100) int size,
            @RequestParam(name = "keyword", required = false) String keyword,
            @RequestParam(name = "category", required = false) String category,
            @RequestParam(name = "minPrice", required = false) BigDecimal minPrice,
            @RequestParam(name = "maxPrice", required = false) BigDecimal maxPrice,
            @RequestParam(name = "sortBy", defaultValue = "productName") String sortBy,
            @RequestParam(name = "sortDirection", defaultValue = "ASC") String sortDirection
    ) {
        return ResponseEntity.ok(this.service.fetchAllProducts(page, size, keyword, category, minPrice, maxPrice, sortBy, sortDirection));
    }

    @GetMapping("/{id}")
    public ResponseEntity<ApiResponse<ProductResponse>> fetchProductById(@PathVariable UUID id) {
        return ResponseEntity.ok(this.service.fetchProductById(id));
    }

    @PostMapping
    @RateLimit(name = "products-create", limit = 10, window = 60, cooldown = 15, key = RateLimit.KeyType.IP)
    public ResponseEntity<ApiResponse<ProductResponse>> createProduct(@Valid @RequestBody ProductRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(this.service.createProduct(request));
    }

    @PutMapping("/{id}")
    @RateLimit(name = "products-update", limit = 20, window = 60, cooldown = 15, key = RateLimit.KeyType.IP)
    public ResponseEntity<ApiResponse<ProductResponse>> updateProduct(@PathVariable UUID id, @Valid @RequestBody ProductRequest request) {
        return ResponseEntity.ok(this.service.updateProduct(id, request));
    }

    @DeleteMapping("/{id}")
    @RateLimit(name = "products-delete", limit = 10, window = 60, cooldown = 15, key = RateLimit.KeyType.IP)
    public ResponseEntity<ApiResponse<Void>> deleteProduct(@PathVariable UUID id) {
        return ResponseEntity.ok(this.service.deleteProduct(id));
    }
}
