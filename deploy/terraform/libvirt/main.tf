locals {
  name = "payflow"
  user = "payflow"
}

# A pool of its own, so that destroy leaves nothing behind.
resource "libvirt_pool" "vm" {
  name   = local.name
  type   = "dir"
  target = { path = "/var/lib/libvirt/images/${local.name}" }
  create = { build = true, start = true, autostart = true }
  destroy = {
    delete = true
  }
}

resource "libvirt_volume" "base" {
  name   = "base.qcow2"
  pool   = libvirt_pool.vm.name
  target = { format = { type = "qcow2" } }
  create = { content = { url = pathexpand(var.image) } }
}

resource "libvirt_volume" "disk" {
  name          = "disk.qcow2"
  pool          = libvirt_pool.vm.name
  capacity      = var.disk_gib
  capacity_unit = "GiB"
  target        = { format = { type = "qcow2" } }
  backing_store = {
    path   = libvirt_volume.base.path
    format = { type = "qcow2" }
  }
}

resource "libvirt_cloudinit_disk" "seed" {
  name = "${local.name}-seed"
  meta_data = yamlencode({
    instance-id    = local.name
    local-hostname = local.name
  })
  user_data = "#cloud-config\n${yamlencode({
    ssh_pwauth = false
    users = [{
      name                = local.user
      shell               = "/bin/bash"
      sudo                = "ALL=(ALL) NOPASSWD:ALL"
      lock_passwd         = true
      ssh_authorized_keys = [trimspace(file(pathexpand(var.ssh_public_key)))]
    }]
  })}"
}

resource "libvirt_volume" "seed" {
  name   = "seed.iso"
  pool   = libvirt_pool.vm.name
  create = { content = { url = libvirt_cloudinit_disk.seed.path } }
}

resource "libvirt_domain" "vm" {
  name        = local.name
  type        = "kvm"
  vcpu        = var.vcpu
  memory      = var.memory_gib
  memory_unit = "GiB"
  running     = true

  cpu = { mode = "host-passthrough" }
  os = {
    type         = "hvm"
    type_arch    = "x86_64"
    type_machine = "q35"
  }
  features = { acpi = true }

  devices = {
    # By path, not by pool and volume: only then does libvirt's AppArmor profile let QEMU read the
    # base image behind the disk.
    disks = [
      {
        source = { file = { file = libvirt_volume.disk.path } }
        target = { dev = "vda", bus = "virtio" }
        driver = { type = "qcow2" }
      },
      {
        device = "cdrom"
        source = { file = { file = libvirt_volume.seed.path } }
        target = { dev = "sda", bus = "sata" }
      },
    ]
    interfaces = [{
      model       = { type = "virtio" }
      source      = { network = { network = "default" } }
      wait_for_ip = { source = "lease", timeout = 180 }
    }]
    # `virsh console payflow` is the way in when SSH does not answer.
    serials = [{ target = { port = 0 } }]
  }
}

data "libvirt_domain_interface_addresses" "vm" {
  domain = libvirt_domain.vm.name
  source = "lease"
}
