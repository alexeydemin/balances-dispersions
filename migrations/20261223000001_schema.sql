-- Data model: DESIGN.md section 4. Money is integer centavos.

CREATE TABLE balances (
    company_id            text PRIMARY KEY,
    saldo_total           bigint NOT NULL DEFAULT 0, -- can be negative (contracargo)
    ultima_transaccion_id text,
    actualizado_al        timestamptz
);

CREATE TABLE availability_totals (
    company_id            text   NOT NULL REFERENCES balances,
    fecha_disponibilidad  date   NOT NULL,
    monto                 bigint NOT NULL, -- signed sum
    PRIMARY KEY (company_id, fecha_disponibilidad)
);

CREATE TABLE dispersions (
    dispersion_id   text   PRIMARY KEY DEFAULT 'dsp_' || gen_random_uuid(),
    company_id      text   NOT NULL REFERENCES balances,
    fecha           date   NOT NULL, -- payout day
    monto           bigint NOT NULL, -- signed sum
    transacciones   bigint NOT NULL CHECK (transacciones > 0),
    estado          text   NOT NULL DEFAULT 'proyectada'
                    CHECK (estado IN ('proyectada', 'enviada', 'pagada', 'fallida', 'absorbida')),
    absorbida_por   text,
    intentos        int    NOT NULL DEFAULT 0 CHECK (intentos >= 0),
    cuenta_bancaria jsonb,
    payout_id       text,
    ultimo_error    text,
    creada_en       timestamptz NOT NULL DEFAULT now(),
    enviada_en      timestamptz,
    resuelta_en     timestamptz,
    UNIQUE (company_id, fecha),
    UNIQUE (company_id, dispersion_id), -- target of the FK below
    -- absorbed only by a dispersion of the same company
    FOREIGN KEY (company_id, absorbida_por) REFERENCES dispersions (company_id, dispersion_id),
    CONSTRAINT dispersions_absorbida_por CHECK ((estado = 'absorbida') = (absorbida_por IS NOT NULL)),
    -- only a dispersion that was never sent can be absorbed
    CONSTRAINT dispersions_sent_has_intentos CHECK ((estado IN ('proyectada', 'absorbida')) = (intentos = 0)),
    -- every attempt is sent to the account stored at freeze
    CONSTRAINT dispersions_sent_has_account
        CHECK (intentos = 0 OR (cuenta_bancaria IS NOT NULL AND enviada_en IS NOT NULL)),
    -- a payout is sent only when its total is above 0
    CONSTRAINT dispersions_sent_monto_positive CHECK (intentos = 0 OR monto > 0)
);

CREATE TABLE transactions (
    transaction_id        text   PRIMARY KEY,
    -- No FK to balances: it made a 500-row insert 2x slower (measured), and inserts are
    -- the limit at 10x load. The balance row is created and locked before every insert.
    company_id            text   NOT NULL,
    -- Order inside a company: rows are inserted under its balance lock.
    -- Keep the sequence CACHE 1: a cache per session would break this order.
    seq                   bigint GENERATED ALWAYS AS IDENTITY,
    tipo                  text   NOT NULL CHECK (tipo IN ('cargo', 'devolucion', 'contracargo')),
    monto                 bigint NOT NULL CHECK (monto > 0),
    estado                text   NOT NULL CHECK (estado IN ('aplicada', 'rechazada')),
    fecha_creacion        timestamptz NOT NULL,
    fecha_disponibilidad  date   NOT NULL,
    fecha_dispersion      date, -- payout day; NULL if rechazada
    CONSTRAINT transactions_only_devolucion_rechazada CHECK (estado = 'aplicada' OR tipo = 'devolucion'),
    CONSTRAINT transactions_aplicada_has_dispersion CHECK ((estado = 'aplicada') = (fecha_dispersion IS NOT NULL)),
    -- future money is never in an earlier payout
    CONSTRAINT transactions_dispersion_after_disponibilidad CHECK (fecha_dispersion >= fecha_disponibilidad)
);

-- CSV report: rows of one payout day, in order
CREATE INDEX transactions_report ON transactions (company_id, fecha_dispersion, seq);
