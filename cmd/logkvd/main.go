package main

import (
	"logkv-store/pkg/config"
	"logkv-store/pkg/logger"
	"logkv-store/server"
	"go.uber.org/fx"
)

func main() {
	app := fx.New(
		logger.Module("logkv-server"),
		config.Module(),
		server.Module(),
	)

	app.Run()
}
