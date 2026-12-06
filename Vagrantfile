# Test the OMS on Linux virtual machines.
#
#   vagrant up test                            one VM for `make test`
#   vagrant up exchange alpha bravo charlie    fenced three-node Raft cluster
#   OMS_NODES=5 vagrant up exchange alpha bravo charlie delta echo
#
# OMS_NODES (3-10) sets the cluster size. Use the same value for every vagrant
# command, and destroy the cluster VMs before changing it: a node's WAL records
# the member list. OMS_MEMORY sets MB per VM; OMS_BOX picks the base image.

BOX = ENV.fetch("OMS_BOX", "bento/ubuntu-24.04")
MEMORY = Integer(ENV.fetch("OMS_MEMORY", "1536"))

EXCHANGE_IP = "192.168.56.10"
EXCHANGE = "#{EXCHANGE_IP}:27101"

NAMES = %w[alpha bravo charlie delta echo foxtrot golf hotel india juliett].freeze
NODE_COUNT = Integer(ENV.fetch("OMS_NODES", "3"))
raise "OMS_NODES must be between 3 and #{NAMES.size}" unless (3..NAMES.size).cover?(NODE_COUNT)

# alpha is 192.168.56.11, bravo .12, and so on.
NODES = NAMES.first(NODE_COUNT).each_with_index.to_h do |name, index|
  [name, "192.168.56.#{11 + index}"]
end.freeze

BUILD = <<~SH
  set -e
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -q
  apt-get install -y -q build-essential python3
  sudo -u vagrant make -C /vagrant
SH

# Run one OMS process as a systemd service, so it comes back after a reboot.
def service(arguments)
  <<~SH
    set -e
    install -d -o vagrant -g vagrant /home/vagrant/data
    cat > /etc/systemd/system/oms.service <<'UNIT'
    [Unit]
    After=network-online.target
    Wants=network-online.target
    StartLimitIntervalSec=0

    [Service]
    User=vagrant
    ExecStart=/vagrant/build/oms #{arguments}
    Restart=on-failure
    RestartSec=1

    [Install]
    WantedBy=multi-user.target
    UNIT
    systemctl daemon-reload
    systemctl enable oms
    systemctl restart oms
  SH
end

Vagrant.configure("2") do |config|
  config.vm.box = BOX

  # Copy the sources onto each VM's own disk. The host's build/ holds macOS
  # binaries, and the WAL needs a real local filesystem.
  config.vm.synced_folder ".", "/vagrant", type: "rsync",
                          rsync__exclude: [".git/", "build/", ".DS_Store"]

  %w[virtualbox parallels].each do |name|
    config.vm.provider(name) do |provider|
      provider.cpus = 2
      provider.memory = MEMORY
    end
  end

  config.vm.define "test", primary: true do |machine|
    machine.vm.hostname = "oms-test"
    machine.vm.provision "build", type: "shell", inline: BUILD
  end

  config.vm.define "exchange", autostart: false do |machine|
    machine.vm.hostname = "oms-exchange"
    machine.vm.network "private_network", ip: EXCHANGE_IP
    machine.vm.provision "build", type: "shell", inline: BUILD
    machine.vm.provision "service", type: "shell", inline: service(
      "exchange --listen #{EXCHANGE} --wal /home/vagrant/data/exchange.wal " \
      "--gateway-session desk"
    )
  end

  NODES.each do |id, ip|
    peers = NODES.reject { |other, _| other == id }
                 .map { |other, address| "#{other}@#{address}:27211" }
                 .join(",")

    config.vm.define id, autostart: false do |machine|
      machine.vm.hostname = "oms-#{id}"
      machine.vm.network "private_network", ip: ip
      machine.vm.provision "build", type: "shell", inline: BUILD
      machine.vm.provision "service", type: "shell", inline: service(
        "node --listen #{ip}:27111 --wal /home/vagrant/data/#{id}.wal " \
        "--exchange #{EXCHANGE} --gateway-session desk --raft-id #{id} " \
        "--raft-listen #{ip}:27211 --raft-peers #{peers}"
      )
    end
  end
end
