package com.blinkut.checkout.client;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.checkout.domain.ResourceNotFoundException;
import com.blinkut.checkout.domain.TransientDownstreamException;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

import java.time.Duration;
import java.util.UUID;

@Component
public class RestClientInventoryClient implements InventoryClient {

    private final RestClient restClient;
    private final String serviceToken;

    public RestClientInventoryClient(
            @Value("${blinkut.inventory.base-url}") String baseUrl,
            @Value("${blinkut.auth.service-token}") String serviceToken
    ) {
        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(Duration.ofSeconds(3));
        rf.setReadTimeout(Duration.ofSeconds(5));
        this.restClient = RestClient.builder()
                .baseUrl(baseUrl)
                .requestFactory(rf)
                .build();
        this.serviceToken = serviceToken;
    }

    @Override
    public ReservationDetails getReservation(UUID reservationId) {
        try {
            return restClient.get()
                    .uri("/internal/reservations/{id}", reservationId)
                    .header(CorrelationConstants.SERVICE_AUTH_HEADER, serviceToken)
                    .header(CorrelationConstants.CORRELATION_ID_HEADER, correlationId())
                    .retrieve()
                    .body(ReservationDetails.class);
        } catch (HttpClientErrorException.NotFound e) {
            throw new ResourceNotFoundException("Reservation not found: " + reservationId);
        } catch (RestClientResponseException | ResourceAccessException e) {
            throw new TransientDownstreamException("Inventory service error fetching reservation " + reservationId, e);
        }
    }

    @Override
    public ConfirmResult confirmReservation(UUID reservationId) {
        try {
            restClient.post()
                    .uri("/internal/reservations/{id}/confirm", reservationId)
                    .header(CorrelationConstants.SERVICE_AUTH_HEADER, serviceToken)
                    .header(CorrelationConstants.CORRELATION_ID_HEADER, correlationId())
                    .retrieve()
                    .toBodilessEntity();
            return ConfirmResult.CONFIRMED;
        } catch (HttpClientErrorException e) {
            if (e.getStatusCode() == HttpStatus.CONFLICT || e.getStatusCode() == HttpStatus.NOT_FOUND) {
                return ConfirmResult.EXPIRED_OR_CONFLICT;
            }
            throw new TransientDownstreamException("Inventory confirm client error: " + e.getStatusCode(), e);
        } catch (RestClientResponseException | ResourceAccessException e) {
            throw new TransientDownstreamException("Inventory service unavailable during confirm", e);
        }
    }

    @Override
    public void releaseReservation(UUID reservationId) {
        try {
            restClient.post()
                    .uri("/internal/reservations/{id}/release", reservationId)
                    .header(CorrelationConstants.SERVICE_AUTH_HEADER, serviceToken)
                    .header(CorrelationConstants.CORRELATION_ID_HEADER, correlationId())
                    .retrieve()
                    .toBodilessEntity();
        } catch (HttpClientErrorException e) {
            if (e.getStatusCode() == HttpStatus.CONFLICT || e.getStatusCode() == HttpStatus.NOT_FOUND) {
                // Already expired, released, or confirmed; safe no-op during compensation.
                return;
            }
            throw new TransientDownstreamException("Inventory release error: " + e.getStatusCode(), e);
        } catch (RestClientResponseException | ResourceAccessException e) {
            throw new TransientDownstreamException("Inventory service unavailable during release", e);
        }
    }

    private String correlationId() {
        String cid = MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY);
        return (cid == null || cid.isBlank()) ? "checkout-internal" : cid;
    }
}
