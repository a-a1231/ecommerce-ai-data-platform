"""The search stack (beta only): one OpenSearch domain for the table profile vectors.

A stack of its own, so it can be deleted alone (.github/workflows/destroy-search.yml runs
`cdk destroy edp-beta-search`) and CD's deploy lists, which name the three stacks per stage, never
create it again. The domain is billed by the hour while it exists.

  - OpenSearch 2.19 (the latest 2.x), one t3.small.search data node, 10 GB gp3, one AZ, no
    dedicated masters, no replicas needed (the index uses none);
  - encryption at rest, node-to-node encryption, HTTPS only (TLS 1.2 or newer);
  - the domain access policy names two principals, the IAM user akshay-admin and the embed job's
    role, for the data plane (es:ESHttp*) on this domain only. There is no "*" principal and no
    fine-grained access control: an unsigned request is refused;
  - RemovalPolicy DESTROY: deleting the stack deletes the domain and its data (the index can be
    rebuilt from s3 _metadata/embeddings/profiles.jsonl with scripts/search_index.py).

It is the L1 CfnDomain so the access policy can hold the domain's ARN, which is built from its
name, without a helper Lambda or an extra role.
"""

from __future__ import annotations

from aws_cdk import RemovalPolicy, Stack
from aws_cdk import aws_opensearchservice as opensearch
from constructs import Construct

from stacks.common import tag_component, tag_workload
from stages import Stage

ENGINE_VERSION = "OpenSearch_2.19"  # the latest 2.x on this account (aws opensearch list-versions)
INSTANCE_TYPE = "t3.small.search"
VOLUME_GB = 10  # the smallest gp3 volume this instance type accepts
ADMIN_USER = "akshay-admin"  # the IAM user who creates and searches the index from the laptop
TLS_POLICY = "Policy-Min-TLS-1-2-PFS-2023-10"
WORKLOAD = "search"


class SearchStack(Stack):
    def __init__(self, scope: Construct, id: str, *, stage: Stage, **kwargs) -> None:
        super().__init__(scope, id, **kwargs)
        domain_name = stage.search_domain
        domain_arn = f"arn:aws:es:{stage.region}:{stage.account}:domain/{domain_name}"
        principals = [
            f"arn:aws:iam::{stage.account}:user/{ADMIN_USER}",
            f"arn:aws:iam::{stage.account}:role/{stage.resource('metadata-embed-role')}",
        ]
        domain = opensearch.CfnDomain(
            self,
            "SearchDomain",
            domain_name=domain_name,
            engine_version=ENGINE_VERSION,
            cluster_config=opensearch.CfnDomain.ClusterConfigProperty(
                instance_type=INSTANCE_TYPE,
                instance_count=1,
                dedicated_master_enabled=False,
                zone_awareness_enabled=False,
            ),
            ebs_options=opensearch.CfnDomain.EBSOptionsProperty(
                ebs_enabled=True, volume_type="gp3", volume_size=VOLUME_GB
            ),
            encryption_at_rest_options=opensearch.CfnDomain.EncryptionAtRestOptionsProperty(
                enabled=True
            ),
            node_to_node_encryption_options=(
                opensearch.CfnDomain.NodeToNodeEncryptionOptionsProperty(enabled=True)
            ),
            domain_endpoint_options=opensearch.CfnDomain.DomainEndpointOptionsProperty(
                enforce_https=True, tls_security_policy=TLS_POLICY
            ),
            access_policies={
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Principal": {"AWS": principals},
                        "Action": "es:ESHttp*",
                        "Resource": f"{domain_arn}/*",
                    }
                ],
            },
        )
        domain.apply_removal_policy(RemovalPolicy.DESTROY)
        tag_component(domain, "search")
        tag_workload(domain, WORKLOAD)
