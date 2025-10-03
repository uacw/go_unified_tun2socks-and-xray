package unified

import (
	"context"
	"io"
	"log"
	"os"
	"strings"

	"github.com/eycorsican/go-tun2socks/core"
	"github.com/eycorsican/go-tun2socks/proxy/socks"
	xraycore "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf/serial"

	_ "github.com/xtls/xray-core/app/proxyman/inbound"
	_ "github.com/xtls/xray-core/app/proxyman/outbound"
	_ "github.com/xtls/xray-core/proxy/socks"
	_ "github.com/xtls/xray-core/proxy/vless"
	_ "github.com/xtls/xray-core/transport/internet/reality"
	_ "github.com/xtls/xray-core/transport/internet/tcp"

	_ "github.com/xtls/xray-core/main/distro/all"
)

var (
	xrayInstance xraycore.Server
	lwipStack    core.LWIPStack
	ctxCancel    context.CancelFunc
	tunFile      *os.File
)

func StartVPN(tunFd int64, xrayConfig string) error {
	log.Println("Go: Parsing Xray config...")

	// Парсим конфигурацию Xray
	config, err := serial.LoadJSONConfig(strings.NewReader(xrayConfig))
	if err != nil {
		log.Printf("Go: Invalid Xray config: %v", err)
		return err
	}

	log.Println("Go: Starting Xray instance...")

	// Создаем и запускаем Xray
	xrayInstance, err = xraycore.New(config)
	if err != nil {
		log.Printf("Go: Failed to create Xray instance: %v", err)
		return err
	}

	if err := xrayInstance.Start(); err != nil {
		log.Printf("Go: Failed to start Xray instance: %v", err)
		return err
	}

	// Настройки для подключения к локальному SOCKS5 прокси от Xray
	proxyHost := "127.0.0.1"
	proxyPort := uint16(10808)

	log.Printf("Go: Xray started. Setting up tun2socks for fd %d...", tunFd)

	// Создаем контекст с отменой
	var ctx context.Context
	ctx, ctxCancel = context.WithCancel(context.Background())

	// Создаем LWIP стек
	lwipStack = core.NewLWIPStack()

	// Создаем SOCKS обработчики
	tcpHandler := socks.NewTCPHandler(proxyHost, proxyPort)
	udpHandler := socks.NewUDPHandler(proxyHost, proxyPort, 30*1000) // 30 секунд таймаут

	// Регистрируем обработчики (правильные функции из API)
	core.RegisterTCPConnHandler(tcpHandler)
	core.RegisterUDPConnHandler(udpHandler)

	// Преобразуем файловый дескриптор в *os.File
	tunFile = os.NewFile(uintptr(tunFd), "tun")
	if tunFile == nil {
		return io.EOF
	}

	// Регистрируем функцию вывода для записи пакетов в TUN
	core.RegisterOutputFn(func(data []byte) (int, error) {
		return tunFile.Write(data)
	})

	// Запускаем goroutine для чтения пакетов из TUN и отправки их в lwIP стек
	go func() {
		defer tunFile.Close()

		buffer := make([]byte, 1500) // MTU размер
		for {
			select {
			case <-ctx.Done():
				return
			default:
				n, err := tunFile.Read(buffer)
				if err != nil {
					if err != io.EOF {
						log.Printf("Go: Error reading from TUN: %v", err)
					}
					return
				}

				if n > 0 {
					// Отправляем пакет в lwIP стек
					_, err = lwipStack.Write(buffer[:n])
					if err != nil {
						log.Printf("Go: Error writing to lwIP stack: %v", err)
					}
				}
			}
		}
	}()

	log.Println("Go: StartVPN finished successfully.")
	return nil
}

func StopVPN() error {
	log.Println("Go: Stopping services...")

	// Отменяем контекст
	if ctxCancel != nil {
		ctxCancel()
		ctxCancel = nil
	}

	// Останавливаем lwIP стек (правильный API без аргументов)
	if lwipStack != nil {
		if err := lwipStack.Close(); err != nil {
			log.Printf("Go: Failed to close lwipStack: %v", err)
		}
		lwipStack = nil
	}

	// Закрываем TUN файл
	if tunFile != nil {
		if err := tunFile.Close(); err != nil {
			log.Printf("Go: Failed to close TUN file: %v", err)
		}
		tunFile = nil
	}

	// Останавливаем Xray
	if xrayInstance != nil {
		if err := xrayInstance.Close(); err != nil {
			log.Printf("Go: Failed to close Xray instance: %v", err)
		}
		xrayInstance = nil
		log.Println("Go: Xray instance stopped.")
	}

	log.Println("Go: StopVPN finished.")
	return nil
}