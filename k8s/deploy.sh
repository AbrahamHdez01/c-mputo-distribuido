#!/bin/bash
# =============================================================================
# deploy.sh — Levanta TODO el simulador en Kubernetes (Docker Desktop)
#
# Uso:   ./k8s/deploy.sh
#
# Pasos:
#   1. Instala Istio (service mesh → mTLS, métricas, trazas)
#   2. Instala los addons de observabilidad (Prometheus, Grafana, Jaeger, Kiali, Loki)
#   3. Construye las imágenes Docker de los servicios
#   4. Aplica los manifiestos de k8s/ en orden
# Se puede correr varias veces: lo que ya existe solo se actualiza.
# =============================================================================
set -e

cd "$(dirname "$0")/.."           # raíz del proyecto
ISTIO_VERSION=1.31.4
ISTIO_DIR="k8s/.istio/istio-$ISTIO_VERSION"
NS=mercado

paso() { echo ""; echo "▶  $1"; }

# ── 0. Verificaciones ────────────────────────────────────────────────────────
paso "Verificando Docker y Kubernetes..."
docker info >/dev/null 2>&1 || { echo "✗  Docker no está corriendo. Abre Docker Desktop."; exit 1; }
kubectl config use-context docker-desktop >/dev/null 2>&1 || {
    echo "✗  No hay clúster 'docker-desktop'. Actívalo en Docker Desktop → Settings → Kubernetes."; exit 1; }
kubectl get nodes >/dev/null || { echo "✗  Kubernetes aún no responde, espera un momento."; exit 1; }
echo "✓  Clúster: $(kubectl config current-context)"

PRIMERA_VEZ=true
kubectl get namespace $NS >/dev/null 2>&1 && PRIMERA_VEZ=false

# ── 1. Istio ─────────────────────────────────────────────────────────────────
if [ ! -x "$ISTIO_DIR/bin/istioctl" ]; then
    paso "Descargando Istio $ISTIO_VERSION..."
    mkdir -p k8s/.istio
    (cd k8s/.istio && curl -sL https://istio.io/downloadIstio | ISTIO_VERSION=$ISTIO_VERSION sh - >/dev/null)
fi
ISTIOCTL="$ISTIO_DIR/bin/istioctl"

paso "Instalando Istio (puede tardar 1-2 minutos)..."
$ISTIOCTL install -f k8s/istio.yaml -y

# ── 2. Addons de observabilidad ──────────────────────────────────────────────
paso "Instalando Prometheus, Grafana, Jaeger, Kiali y Loki..."
# A veces el primer intento falla porque un CRD aún no está listo: reintentamos.
for i in 1 2 3; do
    kubectl apply -f "$ISTIO_DIR/samples/addons" >/dev/null && break
    echo "   reintentando ($i/3)..."; sleep 5
done

# ── 3. Imágenes ──────────────────────────────────────────────────────────────
# Docker Desktop comparte las imágenes locales con su Kubernetes: no hace falta
# subirlas a ningún registry.
paso "Construyendo imágenes..."
for s in order-service price-service user-service notification-service; do
    docker build -q -t mercado/$s:1.0 services/$s
done
docker build -q -t mercado/gateway:1.0 gateway
docker build -q -t mercado/frontend:1.0 frontend

# ── 4. Manifiestos ───────────────────────────────────────────────────────────
paso "Creando namespace y base de datos..."
kubectl apply -f k8s/00-namespace.yaml
# El esquema de la DB sale del mismo db/init.sql que usa docker-compose
kubectl create configmap db-init -n $NS --from-file=init.sql=db/init.sql \
    --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f k8s/04-mtls.yaml
kubectl delete job kafka-init -n $NS --ignore-not-found >/dev/null
kubectl apply -f k8s/01-infra.yaml

paso "Esperando a PostgreSQL y Kafka..."
kubectl rollout status deployment/postgres -n $NS --timeout=180s
kubectl rollout status deployment/kafka -n $NS --timeout=300s
kubectl wait --for=condition=complete job/kafka-init -n $NS --timeout=180s

paso "Desplegando microservicios, gateways y observabilidad..."
kubectl apply -f k8s/02-microservicios.yaml
kubectl apply -f k8s/03-gateways.yaml
kubectl apply -f k8s/05-observabilidad.yaml

# Si ya estaba desplegado, reiniciamos para que tome las imágenes nuevas.
if [ "$PRIMERA_VEZ" = false ]; then
    kubectl rollout restart deployment -n $NS \
        order-service price-service user-service notification-service \
        gateway nginx-gateway frontend >/dev/null
fi

paso "Esperando a que todo esté arriba..."
for d in order-service price-service user-service notification-service gateway nginx-gateway frontend; do
    kubectl rollout status deployment/$d -n $NS --timeout=180s
done
for d in grafana jaeger kiali prometheus; do
    kubectl rollout status deployment/$d -n istio-system --timeout=300s
done

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║        🚀 Simulador corriendo en Kubernetes          ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Frontend      →  http://localhost:3000              ║"
echo "║  API (nginx)   →  http://localhost:8080              ║"
echo "║  API (gRPC)    →  http://localhost:8090              ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Grafana     →  http://localhost:3001 (métricas+logs)║"
echo "║  Jaeger      →  http://localhost:16686/jaeger trazas ║"
echo "║  Kiali       →  http://localhost:20001 (mesh y mTLS) ║"
echo "║  Prometheus  →  http://localhost:9090                ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Probar todo:  ./k8s/verificar.sh                    ║"
echo "║  Ver pods:     kubectl get pods -n mercado           ║"
echo "╚══════════════════════════════════════════════════════╝"
