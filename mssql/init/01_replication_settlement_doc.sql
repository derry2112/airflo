IF DB_ID(N'SQL_REPLICATE') IS NULL
    CREATE DATABASE SQL_REPLICATE;
GO

USE SQL_REPLICATE;
GO

-- Panjang teks dan presisi angka adalah asumsi lokal karena foto tidak memuat detail tersebut.
IF OBJECT_ID(N'dbo.DOC', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.DOC (
        AMND_STATE          varchar(100) NULL,
        AMND_OFFICER        decimal(19, 0) NULL,
        AMND_DATE           datetime NULL,
        AMND_PREV           decimal(19, 0) NULL,
        ID                  decimal(19, 0) NULL,
        DOC__ORIG__ID       decimal(19, 0) NULL,
        DOC__PREV__ID       decimal(19, 0) NULL,
        DOC__SUMM__ID       decimal(19, 0) NULL,
        NUMBER_OF_SUB_S     decimal(19, 0) NULL,
        NUMBER_IN_CHAIN     decimal(19, 0) NULL,
        ACTION              varchar(100) NULL,
        MESSAGE_CATEGORY    varchar(100) NULL,
        SOURCE_REG_NUM      varchar(100) NULL,
        ACQ_REF_NUMBER      varchar(100) NULL,
        RET_REF_NUMBER      varchar(64) NULL,
        ISS_REF_NUMBER      varchar(100) NULL,
        PS_REF_NUMBER       varchar(100) NULL,
        NW_REF_DATE         datetime NULL,
        AUTH_CODE           varchar(100) NULL,
        IS_AUTHORIZATION    varchar(100) NULL,
        REQUEST_CATEGORY    varchar(100) NULL,
        SERVICE_CLASS       varchar(100) NULL,
        SOURCE_CODE         varchar(100) NULL,
        SOURCE_FEE_CODE     varchar(100) NULL,
        TARGET_CODE         varchar(100) NULL,
        TARGET_FEE_CODE     varchar(100) NULL,
        TRANS_TYPE          decimal(19, 0) NULL,
        SOURCE_CHANNEL      varchar(100) NULL,
        S_CAT               varchar(100) NULL,
        SOURCE_IDT_SCHEME   varchar(100) NULL,
        SOURCE_MEMBER_ID    varchar(100) NULL,
        REC_MEMBER_ID       varchar(100) NULL,
        SOURCE_NUMBER       varchar(100) NULL,
        SOURCE_SPC          varchar(100) NULL,
        SOURCE_ACC_TYPE     varchar(100) NULL,
        SOURCE_CONTRACT     decimal(19, 0) NULL,
        SOURCE_SERVICE      decimal(19, 0) NULL,
        TARGET_CHANNEL      varchar(100) NULL,
        T_CAT               varchar(100) NULL,
        TARGET_IDT_SCHEME   varchar(100) NULL,
        TARGET_MEMBER_ID    varchar(100) NULL,
        SEND_MEMBER_ID      varchar(100) NULL,
        SENDING_BIN         varchar(100) NULL,
        TARGET_BIN_ID       decimal(19, 0) NULL,
        TARGET_NUMBER       varchar(100) NULL,
        TARGET_SPC          varchar(100) NULL,
        TARGET_ACC_TYPE     varchar(100) NULL,
        TARGET_CONTRACT     decimal(19, 0) NULL,
        TARGET_SERVICE      decimal(19, 0) NULL,
        CARD_EXPIRE         varchar(100) NULL,
        CARD_SEQV_NUMBER    varchar(100) NULL,
        MERCHANT_ID         varchar(100) NULL,
        SIC_CODE            varchar(100) NULL,
        TRANS_CONDITION     varchar(100) NULL,
        TRANS_COND_ATTR     decimal(19, 0) NULL,
        SEC_TRANS_COND_ATT  decimal(19, 0) NULL,
        RECONS_CURR         varchar(100) NULL,
        RECONS_AMOUNT       decimal(19, 6) NULL,
        SETTL_CURR          varchar(100) NULL,
        SETTL_AMOUNT        decimal(19, 6) NULL,
        SOURCE_FEE_CURR     varchar(100) NULL,
        SOURCE_FEE_AMOUNT   decimal(19, 6) NULL,
        TARGET_FEE_CURR     varchar(100) NULL,
        TARGET_FEE_AMOUNT   decimal(19, 6) NULL,
        TRANS_DATE          datetime NULL,
        SEC_TRANS_DATE      datetime NULL,
        TRANS_COUNTRY       varchar(100) NULL,
        TRANS_STATE         varchar(100) NULL,
        TRANS_CITY          varchar(100) NULL,
        TRANS_DETAILS       varchar(1000) NULL,
        TRANS_AMOUNT        decimal(19, 6) NULL,
        TRANS_CURR          varchar(100) NULL,
        BIN_RECORD          decimal(19, 0) NULL,
        REASON_CODE         varchar(100) NULL,
        REASON_DETAILS      varchar(1000) NULL,
        REQUIREMENT         varchar(100) NULL,
        POSTING_DATE        datetime NULL,
        FX_SETTL_DATE       datetime NULL,
        POSTING_STATUS      varchar(100) NULL,
        OUTWARD_STATUS      varchar(100) NULL,
        RETURN_CODE         decimal(19, 0) NULL,
        PARTITION_KEY       varchar(100) NULL,
        SYNCH_TAG           varchar(100) NULL,
        ADD_INFO            varchar(1000) NULL
    );
END;
GO

IF COL_LENGTH(N'dbo.DOC', N'RET_REF_NUMBER') IS NULL
    ALTER TABLE dbo.DOC ADD RET_REF_NUMBER varchar(64) NULL;
GO

SET QUOTED_IDENTIFIER ON;

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'dbo.DOC') AND name = N'IX_DOC_RET_REF_NUMBER'
)
    CREATE UNIQUE INDEX IX_DOC_RET_REF_NUMBER ON dbo.DOC (RET_REF_NUMBER)
    WHERE RET_REF_NUMBER IS NOT NULL;
GO
