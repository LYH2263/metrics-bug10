本项目为 Go 库/组件（含配套管理页）：时序指标采集与 Ring TSDB 聚合导出，配套 metricsd。

# go-metrics

Ring TSDB + Rollup Pipeline + Cardinality Guard + Prometheus Export，并提供 HTTP 管理页。

## 构建

```bash
go build -o metricsd ./cmd/metricsd
```
