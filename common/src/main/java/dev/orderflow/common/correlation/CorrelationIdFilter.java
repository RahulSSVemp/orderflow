package dev.orderflow.common.correlation;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** Takes the caller's correlation ID, or makes one, and returns it in the response. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CorrelationIdFilter extends OncePerRequestFilter {

    /** The value ends up in logs and headers, so anything unusual is replaced. */
    private static final Pattern ALLOWED = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String received = request.getHeader(CorrelationId.HTTP_HEADER);
        String correlationId = received != null && ALLOWED.matcher(received).matches()
                ? received
                : UUID.randomUUID().toString();
        response.setHeader(CorrelationId.HTTP_HEADER, correlationId);
        try (var ignored = CorrelationId.use(correlationId)) {
            chain.doFilter(request, response);
        }
    }
}
