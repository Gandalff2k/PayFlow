variable "image" {
  description = "Ubuntu cloud image on this machine; scripts/vm-image.sh downloads and checks it."
  type        = string
  default     = "~/.cache/payflow/ubuntu-26.04-20261212.img"
}

variable "ssh_public_key" {
  description = "Public key file allowed to log in; scripts/vm-key.sh creates the pair."
  type        = string
  default     = "~/.config/payflow/vm_ed25519.pub"
}

variable "vcpu" {
  type    = number
  default = 4
}

variable "memory_gib" {
  type    = number
  default = 8
}

variable "disk_gib" {
  type    = number
  default = 40
}
