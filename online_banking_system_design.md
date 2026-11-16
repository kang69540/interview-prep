# Online Banking System Design

## 1. Design Principles

The central design rule is:

> **The ledger is the source of truth for money. Balances, transaction histories, notifications, and analytics are projections derived from the ledger.**

The system should enforce these invariants:

```text
1. Every posted monetary transaction is balanced.

2. Money is never created or destroyed by an application workflow.

3. A transfer, deposit, or withdrawal has one stable business identity.

4. Retrying the same request does not move money twice.

5. Posted ledger entries are immutable.
   Corrections use reversal and replacement entries.

6. Available balance cannot be spent twice.

7. An ambiguous inter-bank transfer is reconciled before retrying.

8. Every sensitive read, state transition, and monetary action is auditable.
```

For multi-currency transactions, the ledger must balance **within each currency**. A USD debit cannot directly balance a EUR credit without corresponding FX position or clearing entries.

---

## 2. Functional Requirements

The platform supports:

- Secure registration and login from web and mobile
- User and customer creation
- Identity verification and account opening
- Single-owner and potentially joint bank accounts
- Deposits
- Withdrawals
- Transfers between accounts at the same bank
- Transfers to and from other banks
- Same-currency and cross-currency transfers
- Current, available, pending, and held balances
- Transaction history for a requested time range
- Transfer status tracking
- Reversals, returns, and rejected payments
- Statements, notifications, and audit history

---

## 3. Non-Functional Requirements

| Area | Requirement |
|---|---|
| Ledger correctness | Strongly consistent |
| Balance updates | Strongly consistent |
| Monetary operations | Idempotent |
| Transaction query | Near-real-time, potentially eventually consistent by seconds |
| Authentication | MFA and step-up authentication |
| Audit | Append-only and tamper-evident |
| Availability | Multi-zone |
| Disaster recovery | Region-level recovery with explicit write ownership |
| Security | Encryption in transit and at rest |
| Data residency | Regional storage where required |
| External rails | Durable retry, reconciliation, and ambiguous-state handling |

Suggested targets:

```text
Balance and internal-transfer commit:
sub-second under normal conditions

Transaction-history projection:
visible within a few seconds

Internal transfer availability:
99.99% or better

No acknowledged duplicate monetary movement:
business invariant, not merely an SLO
```

---

## 4. High-Level Architecture

```text
                       Web / Mobile Clients
                                |
                                v
                     CDN / WAF / API Gateway
                                |
             +------------------+------------------+
             |                                     |
             v                                     v
     Authentication Service                 Banking API / BFF
             |                                     |
             +------------------+------------------+
                                |
        +-----------------------+------------------------+
        |                       |                        |
        v                       v                        v
Customer / KYC Service    Account Service       Transaction Query
        |                       |                        |
        +-------------+---------+------------------------+
                      |
                      v
                Transfer Service
          deposits, withdrawals, transfers
                      |
        +-------------+-------------+
        |                           |
        v                           v
 Risk / Compliance             FX Service
        |                           |
        +-------------+-------------+
                      |
                      v
                  Ledger Service
              source of monetary truth
                      |
             +--------+---------+
             |                  |
             v                  v
      Core Ledger DB      Transactional Outbox
                                |
                                v
                              Kafka
              +-----------------+------------------+
              |                 |                  |
              v                 v                  v
       Payment Rails      Read Projections    Notifications
       ACH / wires /      transaction list,   email, SMS,
       instant payments   statements          push
              |
              v
       Reconciliation Service
              |
              v
      Bank / network settlement files
```

Cross-cutting components:

```text
Audit Service
Secrets and Token Vault
KMS / HSM
Fraud Detection
Observability
Admin and Operations Portal
```

---

## 5. Core Services

### 5.1 Authentication and Identity Service

Responsibilities:

- Registration and login
- Password or passkey authentication
- MFA
- Device registration
- Session management
- Refresh-token rotation
- Step-up authentication for transfers and beneficiary changes
- Account recovery
- Suspicious-login detection
- Authentication audit logs

The banking core should refer to an identity subject such as:

```text
auth_subject = idp|01JD...
```

It should not normally process passwords itself.

### 5.2 Customer and KYC Service

Responsibilities:

- Customer profile
- Legal identity
- Contact information
- Tax residency
- Identity-verification workflow
- KYC/CIP status
- Risk rating
- Sanctions and watchlist screening
- Customer restrictions
- Document references

State example:

```text
CREATED
   |
   v
IDENTITY_PENDING
   |
   +--> REJECTED
   |
   v
VERIFIED
   |
   v
ACTIVE
```

### 5.3 Account Service

Responsibilities:

- Bank-account creation and lifecycle
- Product type: checking, savings, multicurrency wallet
- Currency
- Ownership and authorized users
- Account status
- Limits and restrictions
- Account-number tokenization
- Links from bank accounts to ledger accounts

The Account Service does not independently calculate money. It reads posted and available balances from the Ledger Service.

### 5.4 Ledger Service

Responsibilities:

- Double-entry accounting
- Ledger-account creation
- Monetary transaction posting
- Balance updates
- Funds holds
- Reversals
- Idempotency
- Transaction sequencing
- Invariant validation
- Ledger reconciliation

Only the Ledger Service should directly write:

```text
ledger_transaction
ledger_entry
account_balance
funds_hold
```

### 5.5 Transfer Service

Responsibilities:

- Intra-bank transfers
- Inter-bank transfers
- Transfer workflow and status
- Beneficiary validation
- Transfer limits
- Idempotency
- Risk and compliance orchestration
- Payment-rail selection
- Cancellation eligibility
- Returns and reversals

### 5.6 Deposit and Withdrawal Service

Responsibilities:

- Cash or check deposit instructions
- External account funding
- ATM or branch withdrawal workflows
- Deposit holds
- Returned deposits
- Deposit settlement
- Withdrawal limits
- Cash or payment-rail integration

A deposit is not simply:

```text
account.balance += amount
```

It is a balanced ledger transaction involving both a customer liability account and an asset or settlement account.

### 5.7 Payment Rail Gateway

Provides adapters for:

- Domestic clearing
- Wire networks
- Instant-payment networks
- International payments
- Correspondent banks
- Regional payment schemes

The core system uses a normalized model:

```text
PaymentInstruction
PaymentAcknowledgement
PaymentSettlement
PaymentReturn
```

### 5.8 FX Service

Responsibilities:

- Obtain FX quotes
- Apply customer spread or fee
- Lock a quote for a short period
- Store quote source and rate
- Create currency-conversion instructions
- Manage rounding
- Post FX gains, losses, and position entries

### 5.9 Risk and Compliance Service

Responsibilities:

- Transaction-risk scoring
- Velocity limits
- Sanctions screening
- AML rules
- Beneficiary risk
- Device and account-takeover signals
- Transfer holds
- Manual review cases

### 5.10 Transaction Query Service

Responsibilities:

- Transaction history by account and time range
- Search and filtering
- Cursor pagination
- Statement-oriented descriptions
- Pending and posted transaction views
- Read-optimized projections

### 5.11 Reconciliation Service

Responsibilities:

- Match expected external payments with rail acknowledgements
- Process settlement files
- Identify missing, duplicated, returned, or mismatched payments
- Repair transfer state
- Open operational cases
- Reconcile ledger clearing accounts

### 5.12 Audit Service

Responsibilities:

- Authentication events
- Profile and beneficiary changes
- Account changes
- Money-movement requests
- Authorization decisions
- Admin actions
- Ledger operations
- Provider requests and responses
- Reconciliation actions

Audit records should be append-only, access-controlled, and preferably copied to immutable or WORM-capable storage.

---

## 6. Data Stores

### Core Relational Databases

| Store | Technology | Consistency |
|---|---|---|
| Identity store | PostgreSQL or managed identity store | Strong |
| Customer/KYC DB | PostgreSQL | Strong |
| Account DB | PostgreSQL | Strong |
| Core ledger DB | PostgreSQL or distributed SQL | Strongest |
| Transfer workflow DB | PostgreSQL | Strong |
| Transaction read model | PostgreSQL partitioned by account/time | Eventually consistent |
| Audit store | Append-only DB plus immutable archive | Durable |

### Supporting Infrastructure

| Component | Use |
|---|---|
| Kafka | Domain events, outbox publication, projections |
| Redis | Sessions, rate limits, non-authoritative caches |
| Object storage | Statements, KYC documents, immutable audit exports |
| KMS/HSM | Encryption keys, payment signing, token protection |
| Search/analytics store | Fraud and operational analytics, not balance authority |

Never authorize a withdrawal solely from a cached balance.

---

## 7. Customer and User Data Model

### `app_user`

```sql
CREATE TABLE app_user (
    user_id              UUID PRIMARY KEY,
    auth_subject         VARCHAR(255) NOT NULL UNIQUE,

    email_normalized     VARCHAR(320) UNIQUE,
    phone_e164           VARCHAR(32),

    status               VARCHAR(32) NOT NULL,
    preferred_locale     VARCHAR(32),
    default_timezone     VARCHAR(64),

    created_at           TIMESTAMPTZ NOT NULL,
    updated_at           TIMESTAMPTZ NOT NULL,

    CHECK (
        status IN (
            'PENDING',
            'ACTIVE',
            'LOCKED',
            'SUSPENDED',
            'CLOSED'
        )
    )
);
```

### `customer`

```sql
CREATE TABLE customer (
    customer_id             UUID PRIMARY KEY,
    user_id                 UUID REFERENCES app_user(user_id),

    customer_type           VARCHAR(32) NOT NULL,
    legal_name_encrypted    BYTEA NOT NULL,
    date_of_birth_encrypted BYTEA,
    tax_residency_country   CHAR(2),

    kyc_status              VARCHAR(32) NOT NULL,
    risk_rating             VARCHAR(32),
    status                  VARCHAR(32) NOT NULL,

    profile_version         BIGINT NOT NULL DEFAULT 1,

    created_at              TIMESTAMPTZ NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL
);
```

---

## 8. Bank Account Schema

### `bank_account`

```sql
CREATE TABLE bank_account (
    account_id             UUID PRIMARY KEY,

    product_type           VARCHAR(32) NOT NULL,
    account_currency       CHAR(3) NOT NULL,

    account_number_token   VARCHAR(255) NOT NULL UNIQUE,
    display_last_four      CHAR(4),

    home_ledger_id         VARCHAR(64) NOT NULL,
    status                 VARCHAR(32) NOT NULL,

    opened_at              TIMESTAMPTZ NOT NULL,
    closed_at              TIMESTAMPTZ,

    version                BIGINT NOT NULL DEFAULT 1,

    CHECK (
        status IN (
            'PENDING',
            'ACTIVE',
            'FROZEN',
            'RESTRICTED',
            'CLOSING',
            'CLOSED'
        )
    )
);
```

A multi-currency customer experience can expose several currency subaccounts:

```text
Customer Wallet
├── USD account
├── EUR account
├── GBP account
└── JPY account
```

### `account_owner`

```sql
CREATE TABLE account_owner (
    account_id          UUID NOT NULL REFERENCES bank_account(account_id),
    customer_id         UUID NOT NULL REFERENCES customer(customer_id),

    owner_role          VARCHAR(32) NOT NULL,
    permissions         JSONB NOT NULL,

    effective_from      TIMESTAMPTZ NOT NULL,
    effective_to        TIMESTAMPTZ,

    PRIMARY KEY (account_id, customer_id)
);
```

---

## 9. Ledger Schema

### 9.1 `ledger_account`

```sql
CREATE TABLE ledger_account (
    ledger_account_id      UUID PRIMARY KEY,

    bank_account_id        UUID,
    ledger_account_type    VARCHAR(64) NOT NULL,
    currency               CHAR(3) NOT NULL,
    normal_balance         VARCHAR(8) NOT NULL,

    status                 VARCHAR(32) NOT NULL,
    home_ledger_id         VARCHAR(64) NOT NULL,

    created_at             TIMESTAMPTZ NOT NULL,

    CHECK (normal_balance IN ('DEBIT', 'CREDIT'))
);
```

Examples:

```text
CUSTOMER_DEPOSIT_LIABILITY
CASH_ASSET
INBOUND_SETTLEMENT
OUTBOUND_SETTLEMENT
INTERBANK_CLEARING
FX_POSITION
FEE_REVENUE
INTEREST_EXPENSE
SUSPENSE
```

### 9.2 `ledger_transaction`

```sql
CREATE TABLE ledger_transaction (
    ledger_transaction_id   UUID PRIMARY KEY,
    business_transaction_id UUID NOT NULL,

    transaction_type        VARCHAR(64) NOT NULL,
    status                  VARCHAR(16) NOT NULL,

    effective_at            TIMESTAMPTZ NOT NULL,
    booked_at               TIMESTAMPTZ NOT NULL,

    reversal_of             UUID,
    idempotency_key         VARCHAR(255) NOT NULL,
    request_hash            VARCHAR(128) NOT NULL,

    metadata                JSONB,

    created_at              TIMESTAMPTZ NOT NULL,

    UNIQUE (business_transaction_id),
    UNIQUE (idempotency_key),

    CHECK (status = 'POSTED')
);
```

### 9.3 `ledger_entry`

```sql
CREATE TABLE ledger_entry (
    ledger_entry_id          UUID PRIMARY KEY,
    ledger_transaction_id    UUID NOT NULL
        REFERENCES ledger_transaction(ledger_transaction_id),

    ledger_account_id        UUID NOT NULL
        REFERENCES ledger_account(ledger_account_id),

    direction                VARCHAR(8) NOT NULL,
    amount_minor             BIGINT NOT NULL,
    currency                 CHAR(3) NOT NULL,

    booked_at                TIMESTAMPTZ NOT NULL,

    entry_sequence           INTEGER NOT NULL,

    CHECK (direction IN ('DEBIT', 'CREDIT')),
    CHECK (amount_minor > 0),

    UNIQUE (
        ledger_transaction_id,
        entry_sequence
    )
);
```

The Ledger Service must enforce:

```text
For every ledger transaction and currency:

SUM(debits) = SUM(credits)
```

---

## 10. Balance and Hold Schema

### `account_balance`

```sql
CREATE TABLE account_balance (
    account_id                UUID PRIMARY KEY
        REFERENCES bank_account(account_id),

    currency                  CHAR(3) NOT NULL,

    posted_balance_minor      BIGINT NOT NULL,
    available_balance_minor   BIGINT NOT NULL,

    pending_credit_minor      BIGINT NOT NULL DEFAULT 0,
    pending_debit_minor       BIGINT NOT NULL DEFAULT 0,
    held_amount_minor         BIGINT NOT NULL DEFAULT 0,

    balance_version           BIGINT NOT NULL DEFAULT 1,
    updated_at                TIMESTAMPTZ NOT NULL
);
```

Definitions:

```text
Posted balance:
sum of finalized ledger entries

Held amount:
funds reserved but not yet posted as an outgoing debit

Available balance:
amount the customer may currently spend
```

### `funds_hold`

```sql
CREATE TABLE funds_hold (
    hold_id                 UUID PRIMARY KEY,
    account_id              UUID NOT NULL,

    business_transaction_id UUID NOT NULL,
    amount_minor            BIGINT NOT NULL,
    currency                CHAR(3) NOT NULL,

    status                  VARCHAR(32) NOT NULL,
    reason                  VARCHAR(64) NOT NULL,

    expires_at              TIMESTAMPTZ,
    captured_at             TIMESTAMPTZ,
    released_at             TIMESTAMPTZ,

    created_at              TIMESTAMPTZ NOT NULL,

    UNIQUE (business_transaction_id),

    CHECK (
        status IN (
            'ACTIVE',
            'CAPTURED',
            'RELEASED',
            'EXPIRED'
        )
    )
);
```

---

## 11. Transfer Schema

### `transfer`

```sql
CREATE TABLE transfer (
    transfer_id                UUID PRIMARY KEY,

    initiated_by_user_id       UUID NOT NULL,

    source_account_id          UUID NOT NULL,
    destination_type           VARCHAR(32) NOT NULL,
    destination_account_id     UUID,
    external_beneficiary_id    UUID,

    source_currency            CHAR(3) NOT NULL,
    destination_currency       CHAR(3) NOT NULL,

    source_amount_minor        BIGINT NOT NULL,
    destination_amount_minor   BIGINT,

    fx_quote_id                UUID,
    rail                       VARCHAR(64),

    status                     VARCHAR(32) NOT NULL,
    failure_code               VARCHAR(128),

    idempotency_key            VARCHAR(255) NOT NULL,
    request_hash               VARCHAR(128) NOT NULL,

    workflow_version           BIGINT NOT NULL DEFAULT 1,

    created_at                 TIMESTAMPTZ NOT NULL,
    updated_at                 TIMESTAMPTZ NOT NULL,
    completed_at               TIMESTAMPTZ,

    UNIQUE (
        initiated_by_user_id,
        idempotency_key
    )
);
```

Status model:

```text
CREATED
   |
   v
AUTHORIZATION_PENDING
   |
   v
SCREENING
   |
   +--> REJECTED
   |
   v
FUNDS_RESERVED
   |
   +--> CANCELLED
   |
   v
SUBMITTED
   |
   +--> UNKNOWN
   +--> FAILED
   +--> RETURNED
   |
   v
SETTLED
```

### `transfer_leg`

```sql
CREATE TABLE transfer_leg (
    transfer_leg_id          UUID PRIMARY KEY,
    transfer_id              UUID NOT NULL REFERENCES transfer(transfer_id),

    leg_type                 VARCHAR(64) NOT NULL,
    status                   VARCHAR(32) NOT NULL,

    amount_minor             BIGINT NOT NULL,
    currency                 CHAR(3) NOT NULL,

    ledger_transaction_id    UUID,
    external_reference       VARCHAR(255),

    created_at               TIMESTAMPTZ NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL,

    UNIQUE (transfer_id, leg_type)
);
```

---

## 12. FX Schema

### `fx_quote`

```sql
CREATE TABLE fx_quote (
    fx_quote_id               UUID PRIMARY KEY,

    base_currency             CHAR(3) NOT NULL,
    quote_currency            CHAR(3) NOT NULL,

    market_rate               DECIMAL(30, 12) NOT NULL,
    customer_rate             DECIMAL(30, 12) NOT NULL,

    source_amount_minor       BIGINT NOT NULL,
    destination_amount_minor  BIGINT NOT NULL,

    rounding_rule             VARCHAR(64) NOT NULL,
    rate_source               VARCHAR(64) NOT NULL,

    expires_at                TIMESTAMPTZ NOT NULL,
    created_at                TIMESTAMPTZ NOT NULL
);
```

---

## 13. External Payment Attempts

```sql
CREATE TABLE external_payment_attempt (
    attempt_id                 UUID PRIMARY KEY,
    transfer_id                UUID NOT NULL,

    provider                   VARCHAR(64) NOT NULL,
    provider_idempotency_key   VARCHAR(255) NOT NULL,
    provider_payment_id        VARCHAR(255),

    attempt_number             INTEGER NOT NULL,
    status                     VARCHAR(32) NOT NULL,

    submitted_at               TIMESTAMPTZ,
    completed_at               TIMESTAMPTZ,

    error_code                 VARCHAR(128),
    response_reference         JSONB,

    UNIQUE (transfer_id, attempt_number),
    UNIQUE (provider, provider_idempotency_key)
);
```

Possible statuses:

```text
CREATED
SENDING
ACCEPTED
REJECTED
UNKNOWN
SETTLED
RETURNED
```

---

## 14. Transaction Read Model

### `account_transaction`

```sql
CREATE TABLE account_transaction (
    account_id               UUID NOT NULL,
    booked_at                TIMESTAMPTZ NOT NULL,
    transaction_id           UUID NOT NULL,

    ledger_transaction_id    UUID NOT NULL,

    transaction_type         VARCHAR(64) NOT NULL,
    direction                VARCHAR(8) NOT NULL,

    amount_minor             BIGINT NOT NULL,
    currency                 CHAR(3) NOT NULL,

    status                   VARCHAR(32) NOT NULL,
    description              TEXT NOT NULL,

    counterparty_name        TEXT,
    counterparty_reference   VARCHAR(255),

    related_transfer_id      UUID,

    source_version           BIGINT NOT NULL,
    created_at               TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (
        account_id,
        booked_at,
        transaction_id
    )
);
```

Index:

```sql
CREATE INDEX account_transaction_time_desc
ON account_transaction (
    account_id,
    booked_at DESC,
    transaction_id DESC
);
```

---

## 15. Idempotency Schema

```sql
CREATE TABLE idempotency_request (
    actor_id              UUID NOT NULL,
    operation             VARCHAR(128) NOT NULL,
    idempotency_key       VARCHAR(255) NOT NULL,

    request_hash          VARCHAR(128) NOT NULL,

    status                VARCHAR(32) NOT NULL,
    resource_type         VARCHAR(64),
    resource_id           UUID,

    response_status       INTEGER,
    response_body         JSONB,

    created_at            TIMESTAMPTZ NOT NULL,
    completed_at          TIMESTAMPTZ,
    expires_at            TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (
        actor_id,
        operation,
        idempotency_key
    )
);
```

Behavior:

```text
same key + same hash
    -> return original outcome

same key + different hash
    -> 409 Conflict
```

---

## 16. Audit Schema

```sql
CREATE TABLE audit_event (
    audit_event_id          UUID PRIMARY KEY,

    actor_type              VARCHAR(32) NOT NULL,
    actor_id                VARCHAR(255) NOT NULL,

    action                  VARCHAR(128) NOT NULL,
    resource_type           VARCHAR(64) NOT NULL,
    resource_id             VARCHAR(255),

    request_id              VARCHAR(255),
    session_id              VARCHAR(255),

    source_ip               INET,
    device_id               VARCHAR(255),

    outcome                 VARCHAR(32) NOT NULL,
    reason_code             VARCHAR(128),

    before_hash             VARCHAR(128),
    after_hash              VARCHAR(128),

    previous_event_hash     VARCHAR(128),
    event_hash              VARCHAR(128) NOT NULL,

    occurred_at             TIMESTAMPTZ NOT NULL,
    metadata                JSONB
);
```

---

## 17. Account Creation Flow

### Digital User Registration

```text
1. User starts registration.
2. Authentication service verifies email or phone.
3. User enrolls MFA or passkey.
4. app_user is created.
5. User receives a restricted session.
```

### Bank Account Opening

```text
1. Customer submits identity and legal information.
2. KYC service verifies identity.
3. Risk and sanctions checks run.
4. Account product validates eligibility.
5. bank_account row is created in PENDING state.
6. Ledger Service creates the corresponding ledger account.
7. Account becomes ACTIVE.
8. Audit and notification events are emitted.
```

---

## 18. Intra-Bank Transfer Flow

```text
Client
   |
   v
Transfer Service
   |
   +--> authorization and limits
   +--> risk checks
   |
   v
Ledger Service
   |
   v
One database transaction
```

Transaction steps:

```text
1. Claim idempotency key.

2. Lock source and destination balance rows
   in deterministic account-ID order.

3. Verify:
   - source account active,
   - destination account eligible,
   - currencies match,
   - available balance sufficient,
   - limits satisfied.

4. Insert ledger transaction.

5. Insert:
   debit source customer ledger account
   credit destination customer ledger account

6. Update both account balances.

7. Insert outbox event.

8. Store idempotent response.

9. Commit.
```

---

## 19. Cross-Currency Intra-Bank Transfer

Example:

```text
Alice sends USD 100.
Bob receives EUR 92.
```

Ledger entries:

```text
USD:
Debit  Alice USD customer account        USD 100
Credit Bank USD FX-position account      USD 100

EUR:
Debit  Bank EUR FX-position account      EUR 92
Credit Bob EUR customer account          EUR 92
```

The transaction records:

```text
fx_quote_id
source amount
destination amount
rate
rounding rule
fee
```

---

## 20. Deposit Flow

### External Inbound Bank Transfer

```text
1. External network sends inbound-payment event.
2. Rail Gateway validates and deduplicates it.
3. Compliance checks run.
4. Reconciliation confirms or provisionally accepts funding.
5. Ledger posts:

   Debit  inbound settlement or cash asset
   Credit customer deposit liability

6. Balance projection updates.
7. Customer receives notification.
```

### Delayed-Settlement Deposit

```text
1. Deposit received.
2. Pending credit is recorded.
3. Product hold policy determines available amount.
4. On settlement, post final ledger transaction.
5. On return, reverse or remove the pending credit.
```

---

## 21. Withdrawal Flow

```text
1. Authenticate and authorize user.
2. Apply transaction limits and risk checks.
3. Lock balance row.
4. Verify available funds.
5. Create funds hold or directly post debit.
6. Submit external instruction if needed.
7. On completion, capture hold and post ledger transaction.
8. On failure, release hold.
```

---

## 22. Inter-Bank Transfer Flow

An inter-bank transfer is a long-running workflow.

```text
CREATED
   |
   v
AUTHORIZED
   |
   v
SCREENED
   |
   v
FUNDS_RESERVED
   |
   v
SUBMITTED_TO_RAIL
   |
   v
ACKNOWLEDGED
   |
   v
SETTLED
```

Failure branches:

```text
REJECTED
FAILED
UNKNOWN
RETURNED
CANCELLED
```

Detailed flow:

```text
1. Client creates transfer with idempotency key.

2. Transfer Service persists transfer in CREATED.

3. Step-up authentication runs if required.

4. Risk and compliance screening runs.

5. Ledger Service creates a hold:
   available balance decreases.

6. Payment Rail Gateway submits instruction
   with transfer_id as the provider idempotency reference.

7. Provider response:
   - accepted,
   - explicitly rejected,
   - ambiguous timeout.

8. If accepted:
   consume hold and post source debit to
   outbound-settlement or clearing account.

9. Settlement and reconciliation events
   move transfer to SETTLED.

10. A rejected or returned transfer creates
    release or reversal entries.
```

---

## 23. Ambiguous External Response

```text
Banking platform                    Payment network

send transfer --------------------> accepted

response <-------------------------- lost

platform times out
```

The platform must not immediately create a second transfer.

Set:

```text
status = UNKNOWN
```

Then:

```text
1. Query provider by client reference or idempotency key.
2. Poll or await callback.
3. Check settlement records.
4. Retry only after the provider confirms the original request
   was not accepted.
5. Escalate unresolved cases.
```

Correctness requires:

```text
stable logical payment identity
+
provider idempotency
+
durable workflow state
+
reconciliation
```

---

## 24. Cross-Shard and Cross-Region Transfers

Use balanced clearing accounts.

Source ledger shard:

```text
Debit  source customer account
Credit outbound inter-shard clearing account
```

Destination ledger shard:

```text
Debit  inbound inter-shard clearing account
Credit destination customer account
```

Workflow:

```text
SOURCE_POSTED
      |
      v
DESTINATION_POSTING
      |
      +--> COMPLETED
      |
      +--> COMPENSATING
```

Each shard remains locally balanced.

---

## 25. Transaction Query API

```http
GET /v1/accounts/{account_id}/transactions
    ?start=2026-10-01T00:00:00Z
    &end=2026-11-01T00:00:00Z
    &status=POSTED
    &limit=100
    &cursor=...
```

Response:

```json
{
  "account_id": "acct-123",
  "start": "2026-10-01T00:00:00Z",
  "end": "2026-11-01T00:00:00Z",
  "transactions": [
    {
      "transaction_id": "txn-456",
      "booked_at": "2026-10-30T15:41:22Z",
      "type": "TRANSFER",
      "direction": "DEBIT",
      "amount": {
        "minor_units": 12500,
        "currency": "USD"
      },
      "status": "POSTED",
      "description": "Transfer to Bob",
      "related_transfer_id": "trf-789"
    }
  ],
  "next_cursor": "..."
}
```

Cursor:

```text
booked_at DESC
transaction_id DESC
```

---

## 26. Public API Design

### Authentication

```http
POST /v1/auth/sessions
POST /v1/auth/challenges/{challenge_id}/verify
```

### Users

```http
POST /v1/users
```

### Accounts

```http
POST /v1/accounts
GET  /v1/accounts
GET  /v1/accounts/{account_id}
GET  /v1/accounts/{account_id}/balances
GET  /v1/accounts/{account_id}/transactions
```

### Deposits

```http
POST /v1/deposits
GET  /v1/deposits/{deposit_id}
```

### Withdrawals

```http
POST /v1/withdrawals
GET  /v1/withdrawals/{withdrawal_id}
```

### Transfers

```http
POST /v1/transfers
GET  /v1/transfers/{transfer_id}
POST /v1/transfers/{transfer_id}/cancel
```

### FX

```http
POST /v1/fx-quotes
GET  /v1/fx-quotes/{fx_quote_id}
```

All monetary mutation endpoints support:

```http
Idempotency-Key: <client-generated UUID>
```

---

## 27. Example Transfer Request

```http
POST /v1/transfers
Idempotency-Key: 2bf4...
```

```json
{
  "source_account_id": "acct-123",
  "destination": {
    "type": "INTERNAL_ACCOUNT",
    "account_id": "acct-456"
  },
  "source_amount": {
    "minor_units": 12500,
    "currency": "USD"
  },
  "description": "Rent contribution"
}
```

External transfer:

```json
{
  "source_account_id": "acct-123",
  "destination": {
    "type": "EXTERNAL_BENEFICIARY",
    "beneficiary_id": "beneficiary-789"
  },
  "source_amount": {
    "minor_units": 12500,
    "currency": "USD"
  },
  "rail_preference": "STANDARD"
}
```

---

## 28. Internal Ledger Posting API

```http
POST /internal/v1/ledger-transactions
Idempotency-Key: ...
```

```json
{
  "business_transaction_id": "trf-123",
  "transaction_type": "INTERNAL_TRANSFER",
  "entries": [
    {
      "ledger_account_id": "alice-ledger",
      "direction": "DEBIT",
      "amount_minor": 12500,
      "currency": "USD"
    },
    {
      "ledger_account_id": "bob-ledger",
      "direction": "CREDIT",
      "amount_minor": 12500,
      "currency": "USD"
    }
  ],
  "metadata": {
    "transfer_id": "trf-123"
  }
}
```

The Ledger Service validates:

```text
entries balanced per currency
accounts active
currency compatible
idempotency valid
funds sufficient where applicable
limits and holds consistent
```

---

## 29. Transaction Boundaries

### Internal Transfer

One database transaction should include:

```text
idempotency claim
source balance lock
destination balance lock
ledger transaction
ledger entries
balance updates
outbox event
stored response
```

### Inter-Bank Transfer

Use:

```text
short local transaction
+
durable workflow
+
outbox events
+
idempotent external call
+
reconciliation
```

Do not hold a database transaction open while calling external networks.

---

## 30. Concurrency Control

For debits and same-bank transfers:

```text
1. Lock account-balance rows.
2. Lock in deterministic account-ID order.
3. Re-read balance after acquiring lock.
4. Validate available balance.
5. Post ledger and update balances.
6. Commit quickly.
```

Example:

```sql
SELECT *
FROM account_balance
WHERE account_id IN (:source, :destination)
ORDER BY account_id
FOR UPDATE;
```

Do not perform external calls while holding balance locks.

---

## 31. Transactional Outbox

```sql
BEGIN;

UPDATE transfer ...;

INSERT INTO outbox_event (
    event_id,
    aggregate_type,
    aggregate_id,
    aggregate_version,
    event_type,
    payload,
    created_at
)
VALUES (...);

COMMIT;
```

Events include:

```text
CustomerVerified
AccountOpened
FundsHeld
FundsReleased
LedgerTransactionPosted
TransferSubmitted
TransferSettled
TransferReturned
ExternalPaymentUnknown
BalanceChanged
```

Consumers must be idempotent and version-aware.

---

## 32. Multi-Region Architecture

```text
                         Global Control Plane
             product config, routing, policy metadata
                                  |
             +--------------------+--------------------+
             |                    |                    |
             v                    v                    v
        US Banking Cell      EU Banking Cell      APAC Banking Cell
        account services     account services     account services
        ledger shard(s)      ledger shard(s)      ledger shard(s)
        payment adapters     payment adapters     payment adapters
```

Each account has:

```text
home_region
home_ledger_id
```

All authoritative writes for an account go to its home ledger.

Within a region:

```text
one database leader per ledger shard
synchronous replicas across availability zones
read replicas for query traffic
```

Across regions:

```text
asynchronous disaster-recovery replication
```

---

## 33. Sharding Strategy

### User and Customer Data

```text
partition by customer_id
```

### Accounts

```text
account_id -> home_ledger_id
```

### Ledger

```text
account_id -> ledger shard
```

Same-shard transfers are atomic.

Cross-shard transfers use clearing accounts and a saga.

### Transaction Read Model

```text
partition by account_id
range partition by booked month
```

### Kafka

```text
account events -> account_id
transfer events -> transfer_id
ledger events -> business_transaction_id
external payment events -> transfer_id
```

---

## 34. Security Architecture

### Authentication

- Passkeys or phishing-resistant MFA
- Password blocklists and secure password hashing
- Device registration
- Risk-based login
- Session revocation
- Short-lived access tokens
- Refresh-token rotation
- Step-up authentication for money movement
- Strong account recovery controls

### Authorization

Check:

```text
user is active
user has access to account
user role permits action
account status permits action
transaction limit permits action
step-up authorization is valid
```

### Encryption

- TLS for all external traffic
- mTLS for internal service communication
- Field-level encryption for tax IDs and bank details
- KMS or HSM-managed keys
- Envelope encryption
- Key rotation
- Provider credentials in a secrets vault

### Payment Protection

- Signed outbound payment messages
- HSM-backed signing keys where required
- Beneficiary cooling periods
- Transaction and device risk scoring
- Rate limiting and velocity controls

---

## 35. Audit Requirements

Record:

```text
login success and failure
MFA enrollment and reset
user recovery
customer data changes
account creation and closure
beneficiary creation
transfer creation
transfer authorization
compliance decision
fund hold and release
ledger posting
provider submission
provider callback
admin override
reconciliation adjustment
```

Audit entries include:

```text
actor
action
resource
request ID
device
IP
authorization decision
policy version
before/after hash
timestamp
outcome
```

---

## 36. Reconciliation and Invariant Checks

Continuously verify:

```text
Every ledger transaction balances per currency.

Materialized account balance equals ledger-derived balance.

All captured holds have corresponding postings.

No active hold is captured twice.

Every settled external payment has a corresponding ledger posting.

Every outgoing clearing balance matches network settlement.

No transfer has more than one successful external payment identity.

Transaction read projections match ledger versions.
```

---

## 37. Failure Scenarios

### Duplicate Client Transfer Request

Protected by:

```text
idempotency key
request hash
unique constraint
stored original response
```

### Service Crashes After Ledger Commit

Retry returns the original posted transaction.

### Kafka Event Redelivery

Projection consumer uses:

```text
event_id
aggregate version
```

### Risk System Unavailable

Outbound transfer remains pending or is rejected according to policy.

### Payment Provider Timeout

Transfer becomes `UNKNOWN`; reconcile before retrying.

### Read Projection Delayed

Balance and transfer-status APIs read authoritative services. Transaction history may lag by seconds and exposes an `as_of` timestamp.

### Database Primary Failure

Promote a synchronous replica with fencing.

### Cross-Shard Destination Unavailable

Source leg remains in an explicit clearing or pending state. The workflow retries or compensates.

---

## 38. Observability

### Authentication

```text
login failure rate
MFA failure rate
recovery attempts
token refresh failures
suspicious device rate
```

### Ledger

```text
posting latency
posting failures
unbalanced transaction attempts
balance-lock wait time
serialization retries
reversal count
```

### Transfers

```text
created
screening
pending
submitted
unknown
settled
returned
failed
age in each state
```

### Payments

```text
provider latency
provider rejection rate
ambiguous timeouts
reconciliation mismatches
duplicate-provider references
settlement delay
```

### Projections

```text
Kafka lag
oldest unprocessed event
ledger-to-query projection delay
balance-reconciliation mismatches
```

Any unbalanced posting attempt, duplicate settlement, or long-lived `UNKNOWN` payment should trigger a critical alert.

---

## 39. Deployment Progression

### Initial Production System

```text
Modular services
One regional PostgreSQL ledger cluster
Synchronous multi-zone replicas
Kafka
Transactional outbox
Separate transaction read model
Payment rail adapters
Redis only for sessions and rate limiting
```

### Growth Stage

```text
Regional cells
Multiple ledger shards
Cross-shard clearing accounts
Dedicated reconciliation service
Dedicated risk platform
Read replicas and partitioned history tables
```

### Global Stage

```text
Regional ledger ownership
Global control plane
Multiple payment rails
Cross-region clearing workflows
Regional data residency
Automated failover with fencing
```

---

## 40. Interview Summary

> Make an immutable double-entry ledger the source of truth for every monetary operation. Customer-facing balances are strongly consistent materializations updated in the same transaction as ledger entries, while transaction-history pages are served from an account- and time-indexed read model populated through ledger events.
>
> Secure login is isolated in an Identity Service supporting MFA, phishing-resistant authenticators, session controls, and step-up authorization. Customer onboarding and bank-account creation are separate workflows because a digital user identity is not the same as a verified banking customer or bank account.
>
> Intra-bank same-currency transfers are completed in one short database transaction that claims the idempotency key, locks affected balances in deterministic order, validates funds, posts balanced ledger entries, updates balances, writes an outbox event, and stores the response. Cross-currency transfers add balanced entries in each currency against FX-position accounts and reference an immutable FX quote.
>
> Inter-bank transfers use a durable state machine. Funds are held, compliance checks run, and a payment instruction is submitted with a stable external idempotency reference. Ambiguous network timeouts enter an `UNKNOWN` state and are reconciled before retry. External settlement and return files are matched against payment obligations and ledger clearing accounts.
>
> At global scale, each account has one home region and ledger owner. Same-shard operations are atomic; cross-shard or cross-region transfers use balanced clearing accounts and an idempotent saga rather than a distributed transaction. Audit records, reconciliation, versioned events, and invariant checks provide defense in depth around the core rule: the same money must never be spent, credited, or transferred twice.
