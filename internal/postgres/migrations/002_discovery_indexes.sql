CREATE INDEX interaction_pairs_blocked_low_idx
    ON interaction_pairs (user_low, user_high)
    WHERE blocked_by IS NOT NULL;

CREATE INDEX interaction_pairs_blocked_high_idx
    ON interaction_pairs (user_high, user_low)
    WHERE blocked_by IS NOT NULL;

CREATE INDEX matches_active_low_idx
    ON matches (user_low, user_high)
    WHERE active;

CREATE INDEX matches_active_high_idx
    ON matches (user_high, user_low)
    WHERE active;
