import { pgTable, text, timestamp, varchar } from 'drizzle-orm/pg-core';

/**
 * Foundational PostgreSQL schema managed via Drizzle ORM.
 * Note: Online user presence is intentionally NOT stored in PostgreSQL;
 * Redis is the sole authoritative store for presence state.
 */
export const serviceMetadata = pgTable('service_metadata', {
  key: varchar('key', { length: 128 }).primaryKey(),
  value: text('value').notNull(),
  updatedAt: timestamp('updated_at', { withTimezone: true })
    .defaultNow()
    .notNull(),
});
