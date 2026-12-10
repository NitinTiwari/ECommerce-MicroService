IF DB_ID(N'PaymentDb') IS NULL
BEGIN
	EXEC(N'CREATE DATABASE [PaymentDb]');
END;
GO

USE [PaymentDb];
GO

IF OBJECT_ID(N'dbo.WalletAccounts', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.WalletAccounts
	(
		Id uniqueidentifier NOT NULL,
		UserId uniqueidentifier NOT NULL,
		Balance decimal(18, 2) NOT NULL,
		Currency nvarchar(3) NOT NULL,
		CreatedAtUtc datetime2 NOT NULL,
		UpdatedAtUtc datetime2 NOT NULL,
		CONSTRAINT PK_WalletAccounts PRIMARY KEY (Id)
	);
END;
GO

IF OBJECT_ID(N'dbo.PaymentMethods', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.PaymentMethods
	(
		Id uniqueidentifier NOT NULL,
		UserId uniqueidentifier NOT NULL,
		WalletAccountId uniqueidentifier NOT NULL,
		Type nvarchar(30) NOT NULL,
		DisplayName nvarchar(100) NOT NULL,
		IsDefault bit NOT NULL,
		IsActive bit NOT NULL,
		CreatedAtUtc datetime2 NOT NULL,
		CONSTRAINT PK_PaymentMethods PRIMARY KEY (Id)
	);
END;
GO

IF OBJECT_ID(N'dbo.Payments', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.Payments
	(
		Id uniqueidentifier NOT NULL,
		OrderId uniqueidentifier NOT NULL,
		UserId uniqueidentifier NOT NULL,
		WalletAccountId uniqueidentifier NOT NULL,
		PaymentMethodId uniqueidentifier NULL,
		Amount decimal(18, 2) NOT NULL,
		RefundedAmount decimal(18, 2) NOT NULL,
		Currency nvarchar(3) NOT NULL,
		Status int NOT NULL,
		FailureReason nvarchar(500) NULL,
		CreatedAtUtc datetime2 NOT NULL,
		CompletedAtUtc datetime2 NULL,
		CONSTRAINT PK_Payments PRIMARY KEY (Id)
	);
END;
GO

IF OBJECT_ID(N'dbo.Refunds', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.Refunds
	(
		Id uniqueidentifier NOT NULL,
		PaymentId uniqueidentifier NOT NULL,
		UserId uniqueidentifier NOT NULL,
		Amount decimal(18, 2) NOT NULL,
		IdempotencyKey nvarchar(100) NOT NULL,
		CreatedAtUtc datetime2 NOT NULL,
		CONSTRAINT PK_Refunds PRIMARY KEY (Id)
	);
END;
GO

IF OBJECT_ID(N'dbo.WalletLedgerEntries', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.WalletLedgerEntries
	(
		Id uniqueidentifier NOT NULL,
		WalletAccountId uniqueidentifier NOT NULL,
		PaymentId uniqueidentifier NULL,
		RefundId uniqueidentifier NULL,
		Type nvarchar(20) NOT NULL,
		Amount decimal(18, 2) NOT NULL,
		BalanceAfter decimal(18, 2) NOT NULL,
		IdempotencyKey nvarchar(180) NOT NULL,
		CreatedAtUtc datetime2 NOT NULL,
		CONSTRAINT PK_WalletLedgerEntries PRIMARY KEY (Id)
	);
END;
GO

IF OBJECT_ID(N'dbo.OutboxMessages', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.OutboxMessages
	(
		Id uniqueidentifier NOT NULL,
		Topic nvarchar(max) NOT NULL,
		[Key] nvarchar(max) NOT NULL,
		EventType nvarchar(max) NOT NULL,
		Payload nvarchar(max) NOT NULL,
		OccurredOnUtc datetime2 NOT NULL,
		ProcessedOnUtc datetime2 NULL,
		Error nvarchar(max) NULL,
		CONSTRAINT PK_OutboxMessages PRIMARY KEY (Id)
	);
END;
GO

IF OBJECT_ID(N'dbo.ProcessedEvents', N'U') IS NULL
BEGIN
	CREATE TABLE dbo.ProcessedEvents
	(
		EventId uniqueidentifier NOT NULL,
		ProcessedOnUtc datetime2 NOT NULL,
		CONSTRAINT PK_ProcessedEvents PRIMARY KEY (EventId)
	);
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_WalletAccounts_UserId' AND object_id = OBJECT_ID(N'dbo.WalletAccounts'))
	CREATE UNIQUE INDEX IX_WalletAccounts_UserId ON dbo.WalletAccounts (UserId);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_PaymentMethods_UserId_Type' AND object_id = OBJECT_ID(N'dbo.PaymentMethods'))
	CREATE UNIQUE INDEX IX_PaymentMethods_UserId_Type ON dbo.PaymentMethods (UserId, Type);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_Payments_OrderId' AND object_id = OBJECT_ID(N'dbo.Payments'))
	CREATE UNIQUE INDEX IX_Payments_OrderId ON dbo.Payments (OrderId);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_Refunds_PaymentId_IdempotencyKey' AND object_id = OBJECT_ID(N'dbo.Refunds'))
	CREATE UNIQUE INDEX IX_Refunds_PaymentId_IdempotencyKey ON dbo.Refunds (PaymentId, IdempotencyKey);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_WalletLedgerEntries_IdempotencyKey' AND object_id = OBJECT_ID(N'dbo.WalletLedgerEntries'))
	CREATE UNIQUE INDEX IX_WalletLedgerEntries_IdempotencyKey ON dbo.WalletLedgerEntries (IdempotencyKey);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_OutboxMessages_ProcessedOnUtc' AND object_id = OBJECT_ID(N'dbo.OutboxMessages'))
	CREATE INDEX IX_OutboxMessages_ProcessedOnUtc ON dbo.OutboxMessages (ProcessedOnUtc);
GO
