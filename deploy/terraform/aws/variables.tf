variable "ssh_from" {
  description = "The only addresses that may open SSH, as a CIDR; scripts/cloud-env.sh finds the owner's."
  type        = string
}

variable "ssh_public_key" {
  description = "Public key file allowed to log in; scripts/vm-key.sh creates the pair."
  type        = string
  default     = "~/.config/payflow/vm_ed25519.pub"
}

variable "instance_type" {
  description = "4 vCPU and 8 GB, the size of the local VM; t3.xlarge has 16 GB."
  type        = string
  default     = "c6a.xlarge"
}

variable "disk_gib" {
  type    = number
  default = 40
}
