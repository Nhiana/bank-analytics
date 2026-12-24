# ======================= v2: the same API container on EKS (Kubernetes) =======================
# Only created with enable_eks = true. The app itself is deployed with kubectl: k8s/bank-api.yaml

locals {
  eks_count = var.enable_eks ? 1 : 0
}

resource "aws_iam_role" "eks_cluster" {
  count = local.eks_count
  name  = "${local.prefix}-v2-eks-cluster-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "eks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "eks_cluster" {
  count      = local.eks_count
  role       = aws_iam_role.eks_cluster[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_iam_role" "eks_node" {
  count = local.eks_count
  name  = "${local.prefix}-v2-eks-node-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

resource "aws_iam_role_policy_attachment" "eks_node" {
  for_each   = var.enable_eks ? toset(["AmazonEKSWorkerNodePolicy", "AmazonEKS_CNI_Policy", "AmazonEC2ContainerRegistryReadOnly"]) : toset([])
  role       = aws_iam_role.eks_node[0].name
  policy_arn = "arn:aws:iam::aws:policy/${each.key}"
}

resource "aws_eks_cluster" "main" {
  count    = local.eks_count
  name     = "${local.prefix}-eks"
  role_arn = aws_iam_role.eks_cluster[0].arn

  access_config {
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = true # whoever runs terraform apply may use kubectl
  }

  vpc_config {
    subnet_ids              = data.aws_subnets.default.ids
    endpoint_private_access = true             # nodes talk to the cluster inside the VPC
    endpoint_public_access  = true             # kubectl from my laptop ...
    public_access_cidrs     = [var.my_ip_cidr] # ... and only from my laptop
  }

  depends_on = [aws_iam_role_policy_attachment.eks_cluster]
}

resource "aws_eks_node_group" "main" {
  count           = local.eks_count
  cluster_name    = aws_eks_cluster.main[0].name
  node_group_name = "${local.prefix}-nodes"
  node_role_arn   = aws_iam_role.eks_node[0].arn
  subnet_ids      = data.aws_subnets.default.ids
  instance_types  = ["t3.small"]

  scaling_config {
    desired_size = 1
    min_size     = 1
    max_size     = 2
  }

  depends_on = [aws_iam_role_policy_attachment.eks_node]
}

# Pod Identity: the pod gets the same IAM role as the ECS task, no access keys in the cluster
resource "aws_eks_addon" "pod_identity" {
  count        = local.eks_count
  cluster_name = aws_eks_cluster.main[0].name
  addon_name   = "eks-pod-identity-agent"
  depends_on   = [aws_eks_node_group.main]
}

resource "aws_eks_pod_identity_association" "api" {
  count           = local.eks_count
  cluster_name    = aws_eks_cluster.main[0].name
  namespace       = "bank"
  service_account = "bank-api"
  role_arn        = aws_iam_role.api.arn
}
