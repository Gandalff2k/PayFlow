-- One database per service (ADR 0003). Runs only when the volume is empty.
CREATE DATABASE payments;
CREATE DATABASE vault;
CREATE DATABASE antifraud;
CREATE DATABASE billing;
CREATE DATABASE ledger;
CREATE DATABASE webhooks;
CREATE DATABASE disputes;
CREATE DATABASE settlement;
