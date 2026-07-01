package com.sporty.livetracker.client;

import com.sporty.livetracker.model.dto.response.ScoreApiResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

@Slf4j
@Component
@RequiredArgsConstructor
public class ScoreApiClient {

    private final RestTemplate restTemplate;

    @Value("${score-api.base-url}")
    private String baseUrl;

    public ScoreApiResponse fetchScore(String eventId) {
        String url = baseUrl + "/scores/" + eventId;
        log.debug("Fetching score from {}", url);
        try {
            ScoreApiResponse response = restTemplate.getForObject(url, ScoreApiResponse.class);
            if (response == null) {
                throw new RestClientException("Received null response from score API for eventId=" + eventId);
            }
            return response;
        } catch (RestClientException e) {
            log.error("Failed to fetch score for eventId={}: {}", eventId, e.getMessage());
            throw e;
        }
    }
}
