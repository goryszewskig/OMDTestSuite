CREATE TABLE IF NOT EXISTS dq_score_history (
    id                  INT AUTO_INCREMENT PRIMARY KEY,
    table_fqn           VARCHAR(255)  NOT NULL,
    score_completeness  DECIMAL(5,2),
    score_freshness     DECIMAL(5,2),
    score_accuracy      DECIMAL(5,2),
    score_consistency   DECIMAL(5,2),
    dq_score            DECIMAL(5,2)  NOT NULL,
    dq_tier             VARCHAR(20)   NOT NULL,
    recorded_at         DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_table_fqn (table_fqn),
    INDEX idx_recorded  (recorded_at)
);
