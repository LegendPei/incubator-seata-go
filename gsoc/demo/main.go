package main

import (
	"fmt"
	"time"

	"seata.apache.org/seata-go/v2/pkg/discovery"
	"seata.apache.org/seata-go/v2/pkg/util/flagext"
)

func main() {
	serviceConfig := &discovery.ServiceConfig{
		VgroupMapping: flagext.StringMap{
			"default_tx_group": "default",
		},
	}
	registryConfig := &discovery.RegistryConfig{
		Type: "nacos",
		Nacos: discovery.NacosConfig{
			Application: "seata-server",
			ServerAddr:  "127.0.0.1:8848",
			Group:       "SEATA_GROUP",
			Cluster:     "default",
		},
	}

	fmt.Println("初始化 Nacos 注册中")
	discovery.InitRegistry(serviceConfig, registryConfig)
	registry := discovery.GetRegistry()

	// 查询实例
	fmt.Println("\n查询服务实例")
	instances, err := registry.Lookup("default_tx_group")
	if err != nil {
		fmt.Printf("查询失败: %v\n", err)
	} else {
		fmt.Printf("发现 %d 个实例:\n", len(instances))
		for _, inst := range instances {
			fmt.Printf("  -> %s:%d\n", inst.Addr, inst.Port)
		}
	}

	// 等待 30 秒，期间可以在 Nacos 控制台增删实例
	fmt.Println("\n等待 5 秒，请在 Nacos 控制台增删实例观察变化")
	time.Sleep(5 * time.Second)

	// 再次查询
	fmt.Println("\n再次查询服务实例")
	instances, err = registry.Lookup("default_tx_group")
	if err != nil {
		fmt.Printf("查询失败: %v\n", err)
	} else {
		fmt.Printf("发现 %d 个实例:\n", len(instances))
		for _, inst := range instances {
			fmt.Printf("  -> %s:%d\n", inst.Addr, inst.Port)
		}
	}

	registry.Close()
	fmt.Println("\nDemo 结束")
}
