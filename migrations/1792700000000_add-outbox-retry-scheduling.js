
export const shorthands = undefined;

export const up = (pgm) => {
  pgm.addColumn("outbox_events", {
    next_attempt_at: {
      type: "timestamptz",
    },
  });

  pgm.createIndex(
    "outbox_events",
    ["next_attempt_at", "locked_until", "created_at"],
    {
      name: "outbox_events_retry_claim_idx",
      where: "published_at IS NULL",
    }
  );
};

export const down = (pgm) => {
  pgm.dropIndex(
    "outbox_events",
    ["next_attempt_at", "locked_until", "created_at"],
    {
      name: "outbox_events_retry_claim_idx",
    }
  );

  pgm.dropColumn("outbox_events", "next_attempt_at");
};
