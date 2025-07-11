package exporter

import (
	"strconv"

	"github.com/gomodule/redigo/redis"
	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"
)

type LuaScriptCollector struct {
	Exporter *Exporter
}

func (l *LuaScriptCollector) extractLuaScriptMetrics(ch chan<- prometheus.Metric, c redis.Conn, filename string, script []byte) error {
	log.Debugf("Evaluating e.options.LuaScript: %s", filename)
	kv, err := redis.StringMap(doRedisCmd(c, "EVAL", script, 0, 0))
	if err != nil {
		log.Errorf("LuaScript error: %v", err)
		l.Exporter.registerConstMetricGauge(ch, "script_result", 0, filename)
		return err
	}

	if len(kv) == 0 {
		log.Debugf("Lua script returned no results")
		l.Exporter.registerConstMetricGauge(ch, "script_result", 2, filename)
		return nil
	}

	for key, stringVal := range kv {
		val, err := strconv.ParseFloat(stringVal, 64)
		if err != nil {
			log.Errorf("Error parsing lua script results, err: %s", err)
			l.Exporter.registerConstMetricGauge(ch, "script_result", 0, filename)
			return err
		}
		l.Exporter.registerConstMetricGauge(ch, "script_values", val, key, filename)
	}
	l.Exporter.registerConstMetricGauge(ch, "script_result", 1, filename)
	return nil
}
