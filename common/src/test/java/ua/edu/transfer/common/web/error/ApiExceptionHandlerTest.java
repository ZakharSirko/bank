package ua.edu.transfer.common.web.error;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.validation.annotation.Validated;
import org.springframework.validation.beanvalidation.MethodValidationPostProcessor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Every error a controller can raise becomes the same RFC 7807 shape, with the status the API contract promises. */
class ApiExceptionHandlerTest {

    record Body(@NotBlank String name) {
    }

    static class AccountNotFound extends NotFoundException {
        AccountNotFound() {
            super("Account not found", "Account with id 42 was not found");
        }
    }

    @RestController
    @Validated
    static class Failing {
        @GetMapping("/not-found") void notFound() { throw new AccountNotFound(); }
        @GetMapping("/conflict") void conflict() { throw new ConflictException("Account is closed"); }
        @GetMapping("/stale") void stale() { throw new ObjectOptimisticLockingFailureException(Object.class, 1); }
        @GetMapping("/duplicate") void duplicate() { throw new DataIntegrityViolationException("uk_iban violated: secret detail"); }
        @GetMapping("/overloaded") void overloaded() { throw new ServiceOverloadedException("Too many sagas in flight"); }
        @GetMapping("/invalid") void invalid() { throw new InvalidRequestException("from must be before to"); }
        @GetMapping("/forbidden") void forbidden() { throw new AccessDeniedException("no"); }
        @GetMapping("/boom") void boom() { throw new IllegalStateException("stack trace must not leak"); }
        @GetMapping("/limited") void limited(@RequestParam @Max(50) int limit) { }
        @PostMapping("/body") void body(@Valid @RequestBody Body body) { }
    }

    private final MockMvc mvc = mvc();

    private static MockMvc mvc() {
        // method validation (@Validated params) needs a proxy, as in a Spring context
        MethodValidationPostProcessor validation = new MethodValidationPostProcessor();
        validation.afterPropertiesSet();
        Object controller = validation.postProcessAfterInitialization(new Failing(), "failing");
        return MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new ApiExceptionHandler()).build();
    }

    private ResultActions problem(ResultActions result, int status, String title) throws Exception {
        return result.andExpect(status().is(status))
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(status))
                .andExpect(jsonPath("$.title").value(title));
    }

    @Test
    void notFound_usesTheResourceSpecificTitle() throws Exception {
        problem(mvc.perform(get("/not-found")), 404, "Account not found")
                .andExpect(jsonPath("$.detail").value("Account with id 42 was not found"));
    }

    @Test
    void conflicts_optimisticLocks_andConstraintRaces_are409() throws Exception {
        problem(mvc.perform(get("/conflict")), 409, "Conflict").andExpect(jsonPath("$.detail").value("Account is closed"));
        problem(mvc.perform(get("/stale")), 409, "Concurrent modification");
        problem(mvc.perform(get("/duplicate")), 409, "Conflict")
                .andExpect(jsonPath("$.detail").value("The request conflicts with the current state of the data"));
    }

    @Test
    void overload_is429_withRetryAfter() throws Exception {
        problem(mvc.perform(get("/overloaded")), 429, "Too many requests").andExpect(header().string("Retry-After", "1"));
    }

    @Test
    void invalidValues_bodyAndParameterValidation_are400_withFieldErrors() throws Exception {
        problem(mvc.perform(get("/invalid")), 400, "Invalid request");
        problem(mvc.perform(post("/body").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"\"}")),
                400, "Validation failed").andExpect(jsonPath("$.errors.name").exists());
        problem(mvc.perform(get("/limited").param("limit", "500")), 400, "Validation failed")
                .andExpect(jsonPath("$.errors.limit").exists());
    }

    @Test
    void accessDenied_is403_andUnexpectedErrors_are500_withoutDetails() throws Exception {
        problem(mvc.perform(get("/forbidden")), 403, "Forbidden");
        problem(mvc.perform(get("/boom")), 500, "Internal error").andExpect(jsonPath("$.detail").value("Unexpected server error"));
    }
}
