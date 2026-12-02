-- Spring runs this before Hibernate. A fresh database has no orders table yet.
DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = to_regclass('orders')
          AND conname = 'orders_status_check'
          AND pg_get_constraintdef(oid) NOT LIKE '%PAYMENT_PENDING%'
    ) THEN
        ALTER TABLE orders DROP CONSTRAINT orders_status_check;
        ALTER TABLE orders ADD CONSTRAINT orders_status_check CHECK (status IN (
            'CREATED', 'PAYMENT_PENDING', 'PAID', 'STOCK_REJECTED', 'CANCELLATION_PENDING', 'PAYMENT_FAILED'
        ));
    END IF;
END;
$migration$;
^^^