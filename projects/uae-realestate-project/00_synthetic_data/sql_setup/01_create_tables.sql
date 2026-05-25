-- UAE Real Estate — Azure SQL Database Schema
-- Run this in Azure Portal → SQL Database → Query editor (preview)
-- Or via Azure Data Studio / SSMS connected to uae-realestate-sql.database.windows.net

-- ═══════════════════════════════════════════════════════════════════════════════
-- 1. AGENCIES
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE agencies (
    agency_id           VARCHAR(20)     NOT NULL PRIMARY KEY,
    agency_name         NVARCHAR(100)   NOT NULL,
    emirate             NVARCHAR(50)    NOT NULL,
    rera_license        VARCHAR(30)     NOT NULL,
    founded_year        INT,
    total_agents        INT,
    specialization      NVARCHAR(100),
    tier                NVARCHAR(20),
    avg_commission_pct  FLOAT,
    phone               VARCHAR(20),
    email               NVARCHAR(100),
    website             NVARCHAR(200),
    created_at          DATETIME2       DEFAULT GETUTCDATE(),
    updated_at          DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 2. AGENTS
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE agents (
    agent_id            VARCHAR(20)     NOT NULL PRIMARY KEY,
    agency_id           VARCHAR(20)     NOT NULL REFERENCES agencies(agency_id),
    full_name           NVARCHAR(100)   NOT NULL,
    email               NVARCHAR(100),
    phone               VARCHAR(20),
    rera_permit         VARCHAR(30),
    emirate             NVARCHAR(50),
    specialization      NVARCHAR(100),
    languages           NVARCHAR(200),
    years_experience    INT,
    active              BIT             DEFAULT 1,
    hire_date           DATE,
    created_at          DATETIME2       DEFAULT GETUTCDATE(),
    updated_at          DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 3. PROPERTIES
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE properties (
    property_id         VARCHAR(20)     NOT NULL PRIMARY KEY,
    agency_id           VARCHAR(20)     NOT NULL REFERENCES agencies(agency_id),
    agent_id            VARCHAR(20)     REFERENCES agents(agent_id),
    emirate             NVARCHAR(50)    NOT NULL,
    area                NVARCHAR(100)   NOT NULL,
    property_type       NVARCHAR(50)    NOT NULL,
    bedrooms            INT,
    bathrooms           INT,
    size_sqft           FLOAT,
    floor_number        INT,
    total_floors        INT,
    listing_price_aed   BIGINT,
    annual_rent_aed     BIGINT,
    status              NVARCHAR(20)    DEFAULT 'Available',
    furnished           NVARCHAR(20),
    parking_spaces      INT,
    balcony             BIT,
    gym                 BIT,
    pool                BIT,
    concierge           BIT,
    listed_date         DATE,
    dld_permit          VARCHAR(30),
    view_type           NVARCHAR(50),
    created_at          DATETIME2       DEFAULT GETUTCDATE(),
    updated_at          DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 4. CLIENTS
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE clients (
    client_id           VARCHAR(20)     NOT NULL PRIMARY KEY,
    full_name           NVARCHAR(100)   NOT NULL,
    email               NVARCHAR(100),
    phone               VARCHAR(20),
    nationality         NVARCHAR(50),
    current_emirate     NVARCHAR(50),
    client_type         NVARCHAR(30),
    budget_min_aed      BIGINT,
    budget_max_aed      BIGINT,
    registration_date   DATE,
    source              NVARCHAR(50),
    preferred_areas     NVARCHAR(300),
    preferred_types     NVARCHAR(200),
    created_at          DATETIME2       DEFAULT GETUTCDATE(),
    updated_at          DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 5. PROPERTY TRANSACTIONS
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE property_transactions (
    transaction_id      VARCHAR(20)     NOT NULL PRIMARY KEY,
    property_id         VARCHAR(20)     NOT NULL REFERENCES properties(property_id),
    client_id           VARCHAR(20)     NOT NULL REFERENCES clients(client_id),
    agent_id            VARCHAR(20)     NOT NULL REFERENCES agents(agent_id),
    agency_id           VARCHAR(20)     NOT NULL REFERENCES agencies(agency_id),
    transaction_type    NVARCHAR(10)    NOT NULL,   -- sale / rent
    status              NVARCHAR(20)    NOT NULL,   -- Completed / Cancelled / Pending
    transaction_date    DATE,
    agreed_price_aed    BIGINT,
    listing_price_aed   BIGINT,
    discount_pct        FLOAT,
    commission_aed      BIGINT,
    dld_fee_aed         BIGINT,
    annual_rent_aed     BIGINT,
    cheques_count       INT,
    payment_method      NVARCHAR(30),
    is_mortgage         BIT             DEFAULT 0,
    mortgage_bank       NVARCHAR(100),
    lease_start_date    DATE,
    lease_end_date      DATE,
    days_on_market      INT,
    size_sqft           FLOAT,
    price_per_sqft_aed  FLOAT,
    emirate             NVARCHAR(50),
    area                NVARCHAR(100),
    property_type       NVARCHAR(50),
    area_tier           NVARCHAR(30),
    created_at          DATETIME2       DEFAULT GETUTCDATE(),
    updated_at          DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 6. PROPERTY VIEWINGS
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE property_viewings (
    viewing_id          VARCHAR(20)     NOT NULL PRIMARY KEY,
    transaction_id      VARCHAR(20)     REFERENCES property_transactions(transaction_id),
    property_id         VARCHAR(20)     NOT NULL REFERENCES properties(property_id),
    client_id           VARCHAR(20)     NOT NULL REFERENCES clients(client_id),
    agent_id            VARCHAR(20)     NOT NULL REFERENCES agents(agent_id),
    viewing_date        DATE,
    viewing_time        TIME,
    duration_mins       INT,
    viewing_type        NVARCHAR(20),   -- In-Person / Virtual Tour
    interest_level      NVARCHAR(10),   -- Hot / Warm / Cold
    feedback_score      INT,            -- 1–5
    feedback_notes      NVARCHAR(500),
    converted_to_offer  BIT             DEFAULT 0,
    follow_up_scheduled BIT             DEFAULT 0,
    emirate             NVARCHAR(50),
    area                NVARCHAR(100),
    property_type       NVARCHAR(50),
    created_at          DATETIME2       DEFAULT GETUTCDATE(),
    updated_at          DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- 7. AGENT REVIEWS
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE TABLE agent_reviews (
    review_id               VARCHAR(20)     NOT NULL PRIMARY KEY,
    transaction_id          VARCHAR(20)     NOT NULL REFERENCES property_transactions(transaction_id),
    agent_id                VARCHAR(20)     NOT NULL REFERENCES agents(agent_id),
    agency_id               VARCHAR(20)     NOT NULL REFERENCES agencies(agency_id),
    client_id               VARCHAR(20)     NOT NULL REFERENCES clients(client_id),
    emirate                 NVARCHAR(50),
    review_date             DATE,
    rating                  INT,            -- 1–5
    communication_score     INT,            -- 1–5
    knowledge_score         INT,            -- 1–5
    review_text             NVARCHAR(2000),
    would_recommend         BIT,
    -- AI columns — left NULL here, populated by Silver pipeline (ai_query)
    ai_sentiment            NVARCHAR(20),   -- positive / neutral / negative
    ai_issues_detected      NVARCHAR(500),  -- JSON array of issue flags
    issue_slow_response     BIT,
    issue_misrepresentation BIT,
    issue_overpriced        BIT,
    issue_poor_communication BIT,
    issue_paperwork_legal   BIT,
    created_at              DATETIME2       DEFAULT GETUTCDATE(),
    updated_at              DATETIME2       DEFAULT GETUTCDATE()
);

-- ═══════════════════════════════════════════════════════════════════════════════
-- Indexes for CDC performance
-- ═══════════════════════════════════════════════════════════════════════════════
CREATE INDEX idx_agents_agency       ON agents(agency_id);
CREATE INDEX idx_properties_agent    ON properties(agent_id);
CREATE INDEX idx_properties_emirate  ON properties(emirate, area);
CREATE INDEX idx_txn_client          ON property_transactions(client_id);
CREATE INDEX idx_txn_agent           ON property_transactions(agent_id);
CREATE INDEX idx_txn_date            ON property_transactions(transaction_date);
CREATE INDEX idx_viewings_client     ON property_viewings(client_id);
CREATE INDEX idx_viewings_txn        ON property_viewings(transaction_id);
CREATE INDEX idx_reviews_agent       ON agent_reviews(agent_id);
CREATE INDEX idx_reviews_date        ON agent_reviews(review_date);
