-- RELEASED: the stock was given back, or the release arrived before the reservation did.
ALTER TABLE reservation DROP CONSTRAINT reservation_status_check;
ALTER TABLE reservation ADD CONSTRAINT reservation_status_check
    CHECK (status IN ('RESERVED', 'REJECTED', 'RELEASED'));
