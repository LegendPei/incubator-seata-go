/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package discovery

import (
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"

	"seata.apache.org/seata-go/v2/pkg/util/log"
)

type NacosRegistryService struct {
	namingClient  naming_client.INamingClient
	vgroupMapping map[string]string
	grouplist     map[string][]*ServiceInstance
	rwLock        sync.RWMutex
	nacosConfig   *NacosConfig
	stopCh        chan struct{}
}

func newNacosRegistryService(serviceConfig *ServiceConfig, nacosConfig *NacosConfig) RegistryService {
	if nacosConfig == nil {
		log.Fatalf("nacos config is nil")
		panic("nacos config is nil")
	}

	serverConfigs, err := parseNacosServerAddr(nacosConfig.ServerAddr)
	if err != nil {
		log.Fatalf("failed to parse nacos server addr: %v", err)
		panic(fmt.Sprintf("failed to parse nacos server addr: %v", err))
	}

	clientConfig := constant.ClientConfig{
		NamespaceId: nacosConfig.Namespace,
		Username:    nacosConfig.Username,
		Password:    nacosConfig.Password,
		AccessKey:   nacosConfig.AccessKey,
		SecretKey:   nacosConfig.SecretKey,
		LogLevel:    "warn",
	}

	namingClient, err := clients.NewNamingClient(
		vo.NacosClientParam{
			ClientConfig:  &clientConfig,
			ServerConfigs: serverConfigs,
		},
	)
	if err != nil {
		log.Fatalf("failed to create nacos naming client: %v", err)
		panic(fmt.Sprintf("failed to create nacos naming client: %v", err))
	}

	vgroupMapping := serviceConfig.VgroupMapping
	grouplist := make(map[string][]*ServiceInstance)

	s := &NacosRegistryService{
		namingClient:  namingClient,
		vgroupMapping: vgroupMapping,
		grouplist:     grouplist,
		nacosConfig:   nacosConfig,
		stopCh:        make(chan struct{}),
	}

	// Subscribe to each unique cluster in vgroupMapping
	subscribed := make(map[string]bool)
	for _, cluster := range vgroupMapping {
		if subscribed[cluster] {
			continue
		}
		subscribed[cluster] = true

		// Load existing instances
		instances, err := namingClient.SelectInstances(vo.SelectInstancesParam{
			ServiceName: nacosConfig.Application,
			GroupName:   nacosConfig.Group,
			Clusters:    []string{cluster},
			HealthyOnly: true,
		})
		if err != nil {
			log.Warnf("failed to select instances for cluster %s: %v", cluster, err)
		} else {
			s.rwLock.Lock()
			s.grouplist[cluster] = convertInstances(instances)
			s.rwLock.Unlock()
		}

		// Subscribe for changes
		clusterName := cluster
		err = namingClient.Subscribe(&vo.SubscribeParam{
			ServiceName: nacosConfig.Application,
			GroupName:   nacosConfig.Group,
			Clusters:    []string{clusterName},
			SubscribeCallback: func(services []model.Instance, err error) {
				if err != nil {
					log.Errorf("nacos subscribe callback error for cluster %s: %v", clusterName, err)
					return
				}
				var healthy []*ServiceInstance
				for i := range services {
					if services[i].Healthy && services[i].Enable {
						healthy = append(healthy, &ServiceInstance{
							Addr: services[i].Ip,
							Port: int(services[i].Port),
						})
					}
				}
				s.rwLock.Lock()
				s.grouplist[clusterName] = healthy
				s.rwLock.Unlock()
				log.Infof("nacos instances updated for cluster %s: %d instances", clusterName, len(healthy))
			},
		})
		if err != nil {
			log.Errorf("failed to subscribe to cluster %s: %v", cluster, err)
		}
	}

	return s
}

func (s *NacosRegistryService) Lookup(key string) ([]*ServiceInstance, error) {
	s.rwLock.RLock()
	defer s.rwLock.RUnlock()
	cluster := s.vgroupMapping[key]
	if cluster == "" {
		return nil, fmt.Errorf("vgroup mapping not found for key: %s", key)
	}

	list := s.grouplist[cluster]
	return list, nil
}

func (s *NacosRegistryService) Close() {
	close(s.stopCh)
	s.namingClient.CloseClient()
}

func parseNacosServerAddr(serverAddr string) ([]constant.ServerConfig, error) {
	addrs := strings.Split(serverAddr, ",")
	var configs []constant.ServerConfig
	for _, addr := range addrs {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		parts := strings.Split(addr, ":")
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid nacos server address: %s", addr)
		}
		port, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid nacos server port: %s", parts[1])
		}
		configs = append(configs, constant.ServerConfig{
			IpAddr: parts[0],
			Port:   port,
		})
	}
	if len(configs) == 0 {
		return nil, fmt.Errorf("no valid nacos server address provided")
	}
	return configs, nil
}

func convertInstances(instances []model.Instance) []*ServiceInstance {
	var result []*ServiceInstance
	for i := range instances {
		result = append(result, &ServiceInstance{
			Addr: instances[i].Ip,
			Port: int(instances[i].Port),
		})
	}
	return result
}
