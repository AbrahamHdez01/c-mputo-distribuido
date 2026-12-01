#!/bin/bash
# =============================================================================
# verificar.sh — Demuestra cada requisito de la entrega final
#
#   1. 3 microservicios con 3 réplicas cada uno
#   2. Comunicación segura vía mTLS
#   3. Los 3 pilares de la observabilidad (genera tráfico para verlos)
#
# Uso:   ./k8s/verificar.sh       (después de ./k8s/deploy.sh)
# =============================================================================
cd "$(dirname "$0")/.."
NS=mercado
ISTIOCTL=k8s/.istio/istio-1.31.4/bin/istioctl

titulo() { echo ""; echo "════════ $1 ════════"; }

# ── 1. Réplicas ──────────────────────────────────────────────────────────────
titulo "1. Deployments y ReplicaSets (3 réplicas por microservicio)"
kubectl get deployments,replicasets -n $NS -l 'app in (order-service,price-service,user-service)'

echo ""
echo "Pods (la columna READY dice 2/2 = contenedor del servicio + sidecar de Istio):"
kubectl get pods -n $NS -l 'app in (order-service,price-service,user-service)' -o wide

echo ""
echo "6 peticiones a /prices — cada una la puede contestar una réplica distinta:"
for i in 1 2 3 4 5 6; do
    curl -s -D - -o /dev/null http://localhost:8080/prices | grep -i '^x-instance' | tr -d '\r'
done

# ── 2. mTLS ──────────────────────────────────────────────────────────────────
titulo "2. mTLS"
echo "Política de mTLS del namespace:"
kubectl get peerauthentication -n $NS

POD=$(kubectl get pod -n $NS -l app=order-service -o jsonpath='{.items[0].metadata.name}')
echo ""
echo "Certificado que Istio le dio a $POD (identidad SPIFFE del servicio):"
$ISTIOCTL proxy-config secret "$POD" -n $NS | head -3

echo ""
echo "Prueba A — DENTRO del mesh (nginx-gateway → order-service, con mTLS):"
kubectl exec -n $NS deploy/nginx-gateway -c nginx -- \
    wget -qO- -T 5 http://order-service:8081/health \
    && echo "   ✓ responde: la conexión va cifrada con mTLS"

echo ""
echo "Prueba B — FUERA del mesh (pod SIN sidecar → order-service, texto plano):"
kubectl run prueba-sin-mtls -n default --rm -i --restart=Never --quiet \
    --image=curlimages/curl:8.11.1 -- \
    curl -s -m 5 http://order-service.mercado:8081/health 2>/dev/null \
    && echo "   ✗ respondió (mTLS NO está activo)" \
    || echo "   ✓ conexión rechazada: sin certificado no entra (mTLS STRICT)"

# ── 3. Observabilidad ────────────────────────────────────────────────────────
titulo "3. Generando tráfico para logs, métricas y trazas"
EMAIL="trader$RANDOM@mercado.com"
curl -s -X POST http://localhost:8080/users/create \
    -H 'Content-Type: application/json' \
    -d "{\"name\":\"Trader Prueba\",\"email\":\"$EMAIL\"}" >/dev/null && echo "✓ usuario creado ($EMAIL)"
curl -s -X POST http://localhost:8080/orders/create \
    -H 'Content-Type: application/json' \
    -d '{"symbol":"BTC/USD","side":"BUY","price":60000,"amount":0.1}' >/dev/null && echo "✓ orden creada"
curl -s -X POST http://localhost:8090/grpc/orders/create \
    -H 'Content-Type: application/json' \
    -d '{"symbol":"ETH/USD","side":"SELL","price":3000,"amount":1}' >/dev/null && echo "✓ orden creada vía gRPC"
for i in $(seq 1 20); do
    curl -s -o /dev/null http://localhost:8080/prices
    curl -s -o /dev/null http://localhost:8080/orders
    curl -s -o /dev/null http://localhost:8090/grpc/users
done
echo "✓ 60 peticiones de lectura enviadas"

echo ""
echo "Ahora abre:"
echo "  MÉTRICAS → Grafana  http://localhost:3001  → Dashboards → istio → Istio Service Dashboard"
echo "  LOGS     → Grafana  http://localhost:3001  → Explore → Loki → {namespace=\"mercado\"}"
echo "  TRAZAS   → Jaeger   http://localhost:16686/jaeger → Service: nginx-gateway.mercado → Find Traces"
echo "  MESH     → Kiali    http://localhost:20001 → Traffic Graph → namespace mercado → Display: Security"
