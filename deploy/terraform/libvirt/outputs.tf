output "ip" {
  value = one(flatten([
    for i in data.libvirt_domain_interface_addresses.vm.interfaces : [
      for a in i.addrs : a.addr if a.type == "ipv4"
    ]
  ]))
}

output "user" {
  value = local.user
}
