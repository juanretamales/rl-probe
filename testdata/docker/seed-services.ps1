param(
    [ValidateSet("all", "minio", "redpanda", "qdrant", "opensearch", "redis")]
    [string]$Target = "all"
)

$ErrorActionPreference = "Stop"

function Seed-Minio {
    Write-Host "Seeding local S3 (SeaweedFS) buckets and sample objects..." -ForegroundColor Cyan
    foreach ($b in @("raw-lake", "curated-warehouse", "ml-artifacts")) {
        try { Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:9000/$b" | Out-Null } catch {}
    }
    Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:9000/raw-lake/orders/2026/01/orders.csv" -ContentType "text/csv" -Body "id,customer,amount,currency`n1,cust-01,120.50,USD`n2,cust-02,89.00,USD" | Out-Null
    Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:9000/raw-lake/events/signup.json" -ContentType "application/json" -Body '{"event":"signup","user_id":"u-101","plan":"pro"}' | Out-Null
    Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:9000/ml-artifacts/models/churn-v2/metrics.json" -ContentType "application/json" -Body '{"model":"churn-v2","accuracy":0.91}' | Out-Null
}

function Seed-Redpanda {
    Write-Host "Seeding Redpanda topics and sample events..." -ForegroundColor Cyan
    docker exec rl-local-redpanda rpk topic create orders.events users.activity payments.settled --partitions 3 --replicas 1 2>$null
    '{"order_id":"ord-1001","amount":179.40,"currency":"USD"}' | docker exec -i rl-local-redpanda rpk topic produce orders.events
    '{"user_id":"u-101","action":"login","ip":"10.0.0.1"}' | docker exec -i rl-local-redpanda rpk topic produce users.activity
    '{"payment_id":"pay-501","status":"SETTLED"}' | docker exec -i rl-local-redpanda rpk topic produce payments.settled
}

function Seed-Qdrant {
    Write-Host "Seeding Qdrant collections and sample vectors..." -ForegroundColor Cyan
    $bodyCatalog = @{
        vectors = @{ size = 4; distance = "Cosine" }
    } | ConvertTo-Json -Depth 5
    Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:6333/collections/catalog_embeddings" -ContentType "application/json" -Body $bodyCatalog | Out-Null

    $pointsBody = @{
        points = @(
            @{ id = 1; vector = @(0.12, 0.85, 0.33, 0.44); payload = @{ table = "public.film"; domain = "media" } },
            @{ id = 2; vector = @(0.71, 0.22, 0.64, 0.19); payload = @{ table = "public.customer"; domain = "crm" } }
        )
    } | ConvertTo-Json -Depth 6
    Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:6333/collections/catalog_embeddings/points?wait=true" -ContentType "application/json" -Body $pointsBody | Out-Null
}

function Seed-OpenSearch {
    Write-Host "Seeding OpenSearch indices, mappings and sample documents..." -ForegroundColor Cyan
    $ordersMapping = @{
        mappings = @{
            properties = @{
                order_id = @{ type = "keyword" }
                status   = @{ type = "keyword" }
                total    = @{ type = "double" }
                customer = @{ properties = @{ email = @{ type = "keyword" }; country = @{ type = "keyword" } } }
            }
        }
    } | ConvertTo-Json -Depth 6
    try { Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:9200/ecommerce-orders" -ContentType "application/json" -Body $ordersMapping | Out-Null } catch {}

    $doc1 = @{ order_id = "ORD-1001"; status = "PAID"; total = 179.40; customer = @{ email = "ana@example.org"; country = "CL" } } | ConvertTo-Json -Depth 4
    Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:9200/ecommerce-orders/_doc/1?refresh=true" -ContentType "application/json" -Body $doc1 | Out-Null
}

function Seed-Redis {
    Write-Host "Seeding Redis keys (strings, hashes, lists, sets)..." -ForegroundColor Cyan
    docker exec rl-local-redis redis-cli SET session:user:101 '{"role":"analyst"}' | Out-Null
    docker exec rl-local-redis redis-cli SET session:user:102 '{"role":"viewer"}' | Out-Null
    docker exec rl-local-redis redis-cli HSET cart:101 sku "SKU-1001" qty "2" | Out-Null
    docker exec rl-local-redis redis-cli RPUSH queue:emails "welcome@example.org" | Out-Null
    docker exec rl-local-redis redis-cli SADD tags:featured "electronics" "office" | Out-Null
}

if ($Target -eq "all" -or $Target -eq "minio") { Seed-Minio }
if ($Target -eq "all" -or $Target -eq "redpanda") { Seed-Redpanda }
if ($Target -eq "all" -or $Target -eq "qdrant") { Seed-Qdrant }
if ($Target -eq "all" -or $Target -eq "opensearch") { Seed-OpenSearch }
if ($Target -eq "all" -or $Target -eq "redis") { Seed-Redis }
Write-Host "Seed completed." -ForegroundColor Green
