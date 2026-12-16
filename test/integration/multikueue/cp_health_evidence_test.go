/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Evidence for #21305: MultiKueue dispatches to a connected worker even when
// its ClusterProfile reports ControlPlaneHealthy=False. Set CP_HEALTH_CERT_PLUGIN
// to the built ./cphealthcertplugin binary to run it; it is skipped otherwise.
package multikueue

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	inventoryv1alpha2 "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/admissionchecks/multikueue"
	workloadjob "sigs.k8s.io/kueue/pkg/controller/jobs/job"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	testingjob "sigs.k8s.io/kueue/pkg/util/testingjobs/job"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

var _ = ginkgo.Describe("MultiKueue ClusterProfile ControlPlaneHealthy evidence", ginkgo.Label("area:multikueue", "feature:multikueue"), ginkgo.Ordered, func() {
	const providerName = "cphealth-certs"
	var (
		certFile, keyFile string
		managerNs         *corev1.Namespace
		worker1Ns         *corev1.Namespace
	)

	ginkgo.BeforeAll(func() {
		plugin := os.Getenv("CP_HEALTH_CERT_PLUGIN")
		if plugin == "" {
			ginkgo.Skip("CP_HEALTH_CERT_PLUGIN is not set")
		}
		dir := ginkgo.GinkgoT().TempDir()
		certFile = filepath.Join(dir, "cert.pem")
		keyFile = filepath.Join(dir, "key.pem")
		gomega.Expect(os.WriteFile(certFile, worker1TestCluster.cfg.CertData, 0o600)).To(gomega.Succeed())
		gomega.Expect(os.WriteFile(keyFile, worker1TestCluster.cfg.KeyData, 0o600)).To(gomega.Succeed())

		managerTestCluster.fwk.StartManagerForSpec(managerTestCluster.ctx, managerTestCluster.cfg, func(ctx context.Context, mgr manager.Manager) {
			managerAndMultiKueueSetup(ctx, mgr, 2*time.Second, defaultEnabledIntegrations, config.MultiKueueDispatcherModeAllAtOnce,
				multikueue.WithClusterProfileCRDPresent(true),
				multikueue.WithClusterProfiles(&config.ClusterProfile{
					AccessProviders: []config.ClusterProfileAccessProvider{{
						Name: providerName,
						ExecConfig: clientcmdapi.ExecConfig{
							APIVersion:      "client.authentication.k8s.io/v1",
							Command:         plugin,
							Args:            []string{certFile, keyFile},
							InteractiveMode: clientcmdapi.NeverExecInteractiveMode,
						},
					}},
				}),
			)
		})
	})

	ginkgo.It("dispatches to a connected worker even when its ClusterProfile reports ControlPlaneHealthy=False", func() {
		managerNs = behavioral.CreateNamespaceFromPrefixWithLog(managerTestCluster.ctx, managerTestCluster.client, "mk-cphealth-")
		worker1Ns = behavioral.CreateNamespaceWithLog(worker1TestCluster.ctx, worker1TestCluster.client, managerNs.Name)
		_ = worker1Ns

		ginkgo.By("worker1 queues")
		w1Flavor := utiltestingapi.MakeResourceFlavor(string(multikueueTestFlavor)).Obj()
		behavioral.MustCreate(worker1TestCluster.ctx, worker1TestCluster.client, w1Flavor)
		w1Cq := utiltestingapi.MakeClusterQueue("q1").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(string(multikueueTestFlavor)).Resource(corev1.ResourceCPU, "5").Obj()).Obj()
		behavioral.CreateClusterQueuesAndWaitForActive(worker1TestCluster.ctx, worker1TestCluster.client, w1Cq)
		w1Lq := utiltestingapi.MakeLocalQueue(w1Cq.Name, managerNs.Name).ClusterQueue(w1Cq.Name).Obj()
		behavioral.CreateLocalQueuesAndWaitForActive(worker1TestCluster.ctx, worker1TestCluster.client, w1Lq)

		ginkgo.By("ClusterProfile for worker1 that reports ControlPlaneHealthy=False")
		cp := utiltestingapi.MakeClusterProfile("worker1-cp", managersConfigNamespace.Name).Obj()
		behavioral.MustCreate(managerTestCluster.ctx, managerTestCluster.client, cp)
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(managerTestCluster.client.Get(managerTestCluster.ctx, client.ObjectKeyFromObject(cp), cp)).To(gomega.Succeed())
			cp.Status.AccessProviders = []inventoryv1alpha2.AccessProvider{{
				Name: providerName,
				Cluster: inventoryv1alpha2.Cluster{
					Server:                   worker1TestCluster.cfg.Host,
					CertificateAuthorityData: worker1TestCluster.cfg.CAData,
				},
			}}
			cp.Status.Conditions = []metav1.Condition{{
				Type:               inventoryv1alpha2.ClusterConditionControlPlaneHealthy,
				Status:             metav1.ConditionFalse,
				Reason:             "ManagedClusterKubeAPIServerUnavailable",
				Message:            "The kube-apiserver is not ok",
				LastTransitionTime: metav1.Now(),
			}}
			g.Expect(managerTestCluster.client.Status().Update(managerTestCluster.ctx, cp)).To(gomega.Succeed())
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())

		ginkgo.By("MultiKueueCluster through the ClusterProfile becomes Active")
		mkc := utiltestingapi.MakeMultiKueueCluster("worker1-cp").ClusterProfile(cp.Name).Obj()
		behavioral.MustCreate(managerTestCluster.ctx, managerTestCluster.client, mkc)
		behavioral.ExpectClusterActive(managerTestCluster.ctx, managerTestCluster.client, client.ObjectKeyFromObject(mkc), metav1.ConditionTrue, "Active")

		ginkgo.By("ClusterProfile still reports ControlPlaneHealthy=False")
		gotCP := &inventoryv1alpha2.ClusterProfile{}
		gomega.Expect(managerTestCluster.client.Get(managerTestCluster.ctx, client.ObjectKeyFromObject(cp), gotCP)).To(gomega.Succeed())
		gomega.Expect(gotCP.Status.Conditions).To(gomega.ContainElement(gomega.HaveField("Status", metav1.ConditionFalse)))

		ginkgo.By("manager queues")
		mkConfig := utiltestingapi.MakeMultiKueueConfig("cphealth-config").Clusters(mkc.Name).Obj()
		behavioral.MustCreate(managerTestCluster.ctx, managerTestCluster.client, mkConfig)
		ac := utiltestingapi.MakeAdmissionCheck("cphealth-ac").
			ControllerName(kueue.MultiKueueControllerName).
			Parameters(kueue.SchemeGroupVersion.Group, "MultiKueueConfig", mkConfig.Name).Obj()
		behavioral.CreateAdmissionChecksAndWaitForActive(managerTestCluster.ctx, managerTestCluster.client, ac)
		mFlavor := utiltestingapi.MakeResourceFlavor(string(multikueueTestFlavor)).Obj()
		behavioral.MustCreate(managerTestCluster.ctx, managerTestCluster.client, mFlavor)
		mCq := utiltestingapi.MakeClusterQueue("q1").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(string(multikueueTestFlavor)).Resource(corev1.ResourceCPU, "5").Obj()).
			AdmissionChecks(kueue.AdmissionCheckReference(ac.Name)).Obj()
		behavioral.CreateClusterQueuesAndWaitForActive(managerTestCluster.ctx, managerTestCluster.client, mCq)
		mLq := utiltestingapi.MakeLocalQueue(mCq.Name, managerNs.Name).ClusterQueue(mCq.Name).Obj()
		behavioral.CreateLocalQueuesAndWaitForActive(managerTestCluster.ctx, managerTestCluster.client, mLq)

		ginkgo.By("a Job on the manager is dispatched to worker1")
		job := testingjob.MakeJob("job", managerNs.Name).Queue(kueue.LocalQueueName(mLq.Name)).Obj()
		behavioral.MustCreate(managerTestCluster.ctx, managerTestCluster.client, job)
		wlKey := types.NamespacedName{Name: workloadjob.GetWorkloadNameForJob(job.Name, job.UID), Namespace: managerNs.Name}
		admission := utiltestingapi.MakeAdmission(kueue.ClusterQueueReference(mCq.Name)).
			PodSets(utiltestingapi.MakePodSetAssignment(kueue.DefaultPodSetName).Flavor(corev1.ResourceCPU, multikueueTestFlavor).Obj()).Obj()
		integration.SetQuotaReservation(managerTestCluster.ctx, managerTestCluster.client, wlKey, admission)

		gomega.Eventually(func(g gomega.Gomega) {
			remote := &kueue.Workload{}
			g.Expect(worker1TestCluster.client.Get(worker1TestCluster.ctx, wlKey, remote)).To(gomega.Succeed())
			manager := &kueue.Workload{}
			g.Expect(managerTestCluster.client.Get(managerTestCluster.ctx, wlKey, manager)).To(gomega.Succeed())
			g.Expect(manager.Status.NominatedClusterNames).To(gomega.ContainElement(mkc.Name))
			ginkgo.GinkgoWriter.Printf("RESULT: remote workload %s created on worker1; manager nominated %v\n", wlKey, manager.Status.NominatedClusterNames)
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
	})
})
