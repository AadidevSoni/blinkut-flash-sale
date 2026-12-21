package com.blinkut.observability.correlation;

import com.blinkut.contracts.correlation.CorrelationConstants;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class CorrelationIdFilterTest {

    private final CorrelationIdFilter filter = new CorrelationIdFilter();

    @Test
    void preservesIncomingCorrelationIdAndClearsMdcAfterRequest() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(CorrelationConstants.CORRELATION_ID_HEADER, "corr-abc-123");
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, (req, res) ->
                assertEquals("corr-abc-123", MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY)));

        assertEquals("corr-abc-123", response.getHeader(CorrelationConstants.CORRELATION_ID_HEADER));
        assertNull(MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY));
    }

    @Test
    void generatesCorrelationIdWhenMissing() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();

        filter.doFilter(request, response, new MockFilterChain());

        assertNotNull(response.getHeader(CorrelationConstants.CORRELATION_ID_HEADER));
        assertNull(MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY));
    }
}
