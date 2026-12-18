-- The archive size a first-version reservation declared (Eventemper
-- spec, `V1Calls`: `POST caches {key, version, cacheSize?}`). A chunk
-- whose `Content-Range` reaches past it is refused. NULL when the
-- reservation gave none, and on every second-version or Forgejo
-- reservation.
--
-- Not in upstream's schema; upstream ignores the extra column.
ALTER TABLE uploads ADD COLUMN cacheSize BIGINT;
