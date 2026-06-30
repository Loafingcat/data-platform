# S9 — Kubernetes 배포

전체 스택을 Docker Desktop 내장 Kubernetes(단일 노드)에 raw YAML + kustomize로 배포한다.
설계 결정과 트레이드오프는 `platform/docs/decisions.md`의 **ADR-0012**, 실제 배포 중 겪은
장애와 복구는 그 아래 **부록: S9 실제 배포 중 발생한 장애와 복구**를 참고한다.

## 사전 준비

- Docker Desktop의 Settings → Kubernetes → "Enable Kubernetes" 활성화 (kind/minikube 불필요).
- 컨텍스트가 `docker-desktop`인지 확인: `kubectl config current-context`
- 이미지가 docker-compose 빌드와 동일한 태그로 로컬에 있어야 한다(`imagePullPolicy:
  IfNotPresent`라 레지스트리 push 없이 로컬 이미지를 그대로 쓴다):
  ```
  docker compose -f platform/deploy/docker-compose.yml build
  ```
  생성되는 이미지 태그: `industrial-timeseries-platform-streaming:latest`,
  `industrial-timeseries-platform-api:latest`, `platform-airflow:latest` 등
  (docker-compose 프로젝트명 접두사는 디렉터리명 기준).

## 배포

```bash
cd platform/deploy/k8s/base
kubectl apply -k .
```

`kustomization.yaml`이 `namespace.yaml` → `configmap.yaml`/`secret.yaml` →
스테이트풀(timescaledb/kafka/minio/mongodb) → 스테이트리스 순서로 모든 리소스를 만든다.
namespace는 `platform` 고정.

전체 기동 확인:
```bash
kubectl get pods -n platform -w
```
모든 파드가 `Running`이 되는 데 1~3분 걸릴 수 있다(특히 `timescale/timescaledb` 이미지 최초
pull, Airflow DB 마이그레이션). `airflow-init`은 Job이라 `Completed`가 정상 종료 상태다.

## 접근 방법 (포트포워드)

ClusterIP/headless Service라 클러스터 밖에서 바로 접근할 수 없다. 필요한 서비스만
포트포워드한다:

| 서비스 | 포트포워드 명령 | 접속 |
|---|---|---|
| Grafana | `kubectl port-forward -n platform svc/grafana 3000:3000` | http://localhost:3000 (admin/admin) |
| API (FastAPI) | `kubectl port-forward -n platform svc/api 8000:8000` | http://localhost:8000/docs |
| Airflow 웹서버 | `kubectl port-forward -n platform svc/airflow-webserver 8080:8080` | http://localhost:8080 |
| Prometheus | `kubectl port-forward -n platform svc/prometheus 9090:9090` | http://localhost:9090 |
| MinIO 콘솔 | `kubectl port-forward -n platform svc/minio 9001:9001` | http://localhost:9001 (platform/platform123) |
| TimescaleDB | `kubectl port-forward -n platform svc/timescaledb 5432:5432` | `psql -h localhost -U platform platform` |

각 명령은 foreground로 떠 있는 동안만 유효하다. 여러 개 동시에 쓰려면 터미널을 나누거나
`&`로 백그라운드 실행.

## 스테이트풀 vs 스테이트리스 (ADR-0012 결정 5)

- **StatefulSet + PVC** (영속 데이터 또는 정체성 필요): `timescaledb`, `kafka`, `mongodb`,
  `minio`, `streaming`(체크포인트 + 파티션 정적 배정).
- **Deployment** (정체성 불필요, 그냥 늘리면 됨): `api`(replicas: 2), `collector`,
  `simulator`, `airflow-webserver`, `airflow-scheduler`, `grafana`, `prometheus`.

## streaming 수평 확장 확인

```bash
kubectl get pods -n platform -l app=streaming
# streaming-0/1/2 각각 1/1 Running

# 각 replica가 자기 파티션만 담당하는지 체크포인트 디렉터리로 검증
for i in 0 1 2; do kubectl exec streaming-$i -n platform -- ls /data/checkpoints/kafka_to_timescaledb/; done
# streaming-0 -> partition-0, streaming-1 -> partition-1, streaming-2 -> partition-2
```

`replicas`를 더 늘리려면 Kafka 파티션 수(`kafka.yaml`의 `KAFKA_NUM_PARTITIONS`)부터 같이
늘려야 한다 — `assigned_partitions()`가 ordinal과 파티션 번호를 1:1로 매핑하므로 파티션보다
replica가 많으면 초과분은 할 일이 없다.

## 자원 정리

```bash
kubectl delete -k .
```
PVC는 `kustomization.yaml`에 명시적으로 나열되지 않았으므로 `volumeClaimTemplates`로 만들어진
PVC는 `delete -k`로 삭제되지 않는다 — 데이터까지 완전히 지우려면:
```bash
kubectl delete pvc -n platform --all
```
