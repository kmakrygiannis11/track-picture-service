package com.example.trackpicture.history;

/** What to do with an update that reaches the History. */
public enum HistoryDecision {
    /** First time this update is seen: store it. */
    INSERT,
    /** The same update is already stored (redelivery or replay): nothing to do. */
    DUPLICATE,
    /** An update with the same identity but different content is already stored: keep the stored one and raise it. */
    CONFLICT
}
