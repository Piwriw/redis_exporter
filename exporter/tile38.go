package exporter

import (
	"strings"

	"github.com/gomodule/redigo/redis"
	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"
)

type Tile38Collector struct {
	Exporter *Exporter
}

func (t *Tile38Collector) extractTile38Metrics(ch chan<- prometheus.Metric, c redis.Conn) {
	info, err := redis.Strings(doRedisCmd(c, "SERVER", "EXT"))
	if err != nil {
		log.Errorf("extractTile38Metrics() err: %s", err)
		return
	}

	for i := 0; i < len(info); i += 2 {
		fieldKey := info[i]
		if !strings.HasPrefix(fieldKey, "tile38_") {
			fieldKey = "tile38_" + fieldKey
		}

		fieldValue := info[i+1]
		log.Debugf("tile38   key:%s   val:%s", fieldKey, fieldValue)

		if !t.Exporter.includeMetric(fieldKey) {
			continue
		}

		t.Exporter.parseAndRegisterConstMetric(ch, fieldKey, fieldValue)
	}
}
