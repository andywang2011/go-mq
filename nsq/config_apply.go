package nsq

import (
	"crypto/tls"

	nsqio "github.com/nsqio/go-nsq"
)

// applySecurity turns on TLS and nsqd authentication when they are configured.
// It leaves a caller-supplied NSQConfig alone when neither is set.
func applySecurity(c *nsqio.Config, tlsConf *tls.Config, authSecret string) {
	if tlsConf != nil {
		c.TlsV1 = true
		c.TlsConfig = tlsConf
	}
	if authSecret != "" {
		c.AuthSecret = authSecret
	}
}

func applyProducerConfig(cfg ProducerConfig) *nsqio.Config {
	if cfg.NSQConfig != nil {
		applySecurity(cfg.NSQConfig, cfg.TLSConfig, cfg.AuthSecret)
		return cfg.NSQConfig
	}
	c := nsqio.NewConfig()
	applySecurity(c, cfg.TLSConfig, cfg.AuthSecret)
	if cfg.DialTimeout > 0 {
		c.DialTimeout = cfg.DialTimeout
	} else {
		c.DialTimeout = defaultDialTimeout
	}
	if cfg.ReadTimeout > 0 {
		c.ReadTimeout = cfg.ReadTimeout
	} else {
		c.ReadTimeout = defaultReadTimeout
	}
	if cfg.WriteTimeout > 0 {
		c.WriteTimeout = cfg.WriteTimeout
	} else {
		c.WriteTimeout = defaultWriteTimeout
	}
	c.Snappy = cfg.Snappy
	c.Deflate = cfg.Deflate
	return c
}

func applyConsumerConfig(topo *Topology, cfg ConsumerConfig) *nsqio.Config {
	var c *nsqio.Config
	if cfg.NSQConfig != nil {
		c = cfg.NSQConfig
	} else {
		c = nsqio.NewConfig()
	}
	applySecurity(c, cfg.TLSConfig, cfg.AuthSecret)
	c.MaxAttempts = 0 // enforced by withGiveUp, which never loses the message
	c.MaxInFlight = topo.Concurrency
	if cfg.DisableBackoff {
		c.MaxBackoffDuration = 0
	}
	c.DefaultRequeueDelay = topo.RequeueDelay
	if cfg.LookupdPollInterval > 0 {
		c.LookupdPollInterval = cfg.LookupdPollInterval
	}
	return c
}

func lookupAddresses(cfg ConsumerConfig) []string {
	if len(cfg.LookupAddresses) > 0 {
		return cfg.LookupAddresses
	}
	if cfg.LookupAddress != "" {
		return []string{cfg.LookupAddress}
	}
	return nil
}
