package com.sporty.livetracker.model.message;

import java.time.Instant;

public record ScoreMessage(String eventId, String currentScore, Instant timestamp) {}
