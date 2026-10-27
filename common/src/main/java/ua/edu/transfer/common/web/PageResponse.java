package ua.edu.transfer.common.web;

import org.springframework.data.domain.Page;

import java.util.List;

/** Stable pagination contract of every list endpoint, independent of Spring's Page JSON. */
public record PageResponse<T>(List<T> content, int page, int size, long totalElements, int totalPages) {

    /** Largest page any list endpoint returns; documented in the OpenAPI descriptions. */
    public static final int MAX_PAGE_SIZE = 100;

    public static <T> PageResponse<T> from(Page<T> page) {
        return new PageResponse<>(page.getContent(), page.getNumber(), page.getSize(),
                page.getTotalElements(), page.getTotalPages());
    }
}
