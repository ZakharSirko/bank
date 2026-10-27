package ua.edu.transfer.common.web;

import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class RequestIdFilterTest {

    private static String run(String incoming, AtomicReference<String> seenInMdc) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest();
        if (incoming != null) {
            request.addHeader(RequestIdFilter.HEADER, incoming);
        }
        MockHttpServletResponse response = new MockHttpServletResponse();
        new RequestIdFilter().doFilter(request, response,
                new MockFilterChain() {
                    @Override
                    public void doFilter(jakarta.servlet.ServletRequest req, jakarta.servlet.ServletResponse res) {
                        seenInMdc.set(MDC.get(RequestIdFilter.MDC_KEY));
                    }
                });
        return response.getHeader(RequestIdFilter.HEADER);
    }

    @Test
    void validIncomingIdIsPropagatedToMdcAndResponse() throws Exception {
        AtomicReference<String> mdc = new AtomicReference<>();
        assertThat(run("gw-12345678", mdc)).isEqualTo("gw-12345678");
        assertThat(mdc.get()).isEqualTo("gw-12345678");
        assertThat(MDC.get(RequestIdFilter.MDC_KEY)).isNull();   // cleared after the request
    }

    @Test
    void missingOrSuspiciousIdIsReplaced() throws Exception {
        AtomicReference<String> mdc = new AtomicReference<>();
        String generated = run(null, mdc);
        assertThat(generated).hasSize(36).isEqualTo(mdc.get());
        assertThat(run("bad\nid injected into logs", mdc)).doesNotContain("\n").hasSize(36);
    }
}
