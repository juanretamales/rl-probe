-- AdventureWorks-inspired realistic SQL Server dataset for RL Probe local testing
IF DB_ID('rl_sample') IS NULL
BEGIN
    CREATE DATABASE rl_sample;
END
GO

USE rl_sample;
GO

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Sales')
    EXEC('CREATE SCHEMA Sales');
GO
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'Production')
    EXEC('CREATE SCHEMA Production');
GO

IF OBJECT_ID('Production.ProductCategory', 'U') IS NULL
BEGIN
    CREATE TABLE Production.ProductCategory (
        ProductCategoryID INT IDENTITY(1,1) PRIMARY KEY,
        Name NVARCHAR(50) NOT NULL UNIQUE,
        ModifiedDate DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
    );
END
GO

IF OBJECT_ID('Production.Product', 'U') IS NULL
BEGIN
    CREATE TABLE Production.Product (
        ProductID INT IDENTITY(1,1) PRIMARY KEY,
        Name NVARCHAR(100) NOT NULL,
        ProductNumber NVARCHAR(25) NOT NULL UNIQUE,
        ProductCategoryID INT NOT NULL REFERENCES Production.ProductCategory(ProductCategoryID),
        ListPrice MONEY NOT NULL CHECK (ListPrice >= 0),
        SellStartDate DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
    );
END
GO

IF OBJECT_ID('Sales.Customer', 'U') IS NULL
BEGIN
    CREATE TABLE Sales.Customer (
        CustomerID INT IDENTITY(1,1) PRIMARY KEY,
        AccountNumber VARCHAR(20) NOT NULL UNIQUE,
        FullName NVARCHAR(100) NOT NULL,
        EmailAddress NVARCHAR(100) NULL,
        TerritoryCode VARCHAR(10) NOT NULL
    );
END
GO

IF OBJECT_ID('Sales.SalesOrderHeader', 'U') IS NULL
BEGIN
    CREATE TABLE Sales.SalesOrderHeader (
        SalesOrderID INT IDENTITY(1,1) PRIMARY KEY,
        OrderDate DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
        CustomerID INT NOT NULL REFERENCES Sales.Customer(CustomerID),
        Status TINYINT NOT NULL DEFAULT 1,
        SubTotal MONEY NOT NULL,
        TaxAmt MONEY NOT NULL,
        TotalDue AS (SubTotal + TaxAmt) PERSISTED
    );
    CREATE INDEX IX_SalesOrderHeader_CustomerID ON Sales.SalesOrderHeader(CustomerID);
END
GO

IF NOT EXISTS (SELECT 1 FROM Production.ProductCategory)
BEGIN
    INSERT INTO Production.ProductCategory (Name) VALUES ('Bikes'), ('Components'), ('Clothing'), ('Accessories');
    INSERT INTO Production.Product (Name, ProductNumber, ProductCategoryID, ListPrice) VALUES
        ('Mountain-100 Silver, 38', 'BK-M82S-38', 1, 3399.99),
        ('Road-150 Red, 62', 'BK-R93R-62', 1, 3578.27),
        ('HL Road Frame - Black, 58', 'FR-R92B-58', 2, 1431.50),
        ('Sport-100 Helmet, Blue', 'HL-U509-B', 4, 34.99);

    INSERT INTO Sales.Customer (AccountNumber, FullName, EmailAddress, TerritoryCode) VALUES
        ('AW00011000', 'Jon Yang', 'jon.yang@example.org', 'US-NW'),
        ('AW00011001', 'Eugene Huang', 'eugene.huang@example.org', 'AU'),
        ('AW00011002', 'Ruben Torres', 'ruben.torres@example.org', 'US-SW');

    INSERT INTO Sales.SalesOrderHeader (CustomerID, Status, SubTotal, TaxAmt) VALUES
        (1, 5, 3399.99, 272.00),
        (2, 5, 1466.49, 117.32),
        (3, 1, 3578.27, 286.26);
END
GO

CREATE OR ALTER VIEW Sales.vCustomerOrders AS
SELECT c.CustomerID, c.AccountNumber, c.FullName, COUNT(o.SalesOrderID) AS OrderCount, COALESCE(SUM(o.TotalDue), 0) AS TotalSpent
FROM Sales.Customer c
LEFT JOIN Sales.SalesOrderHeader o ON c.CustomerID = o.CustomerID
GROUP BY c.CustomerID, c.AccountNumber, c.FullName;
GO
