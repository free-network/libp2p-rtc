# chutney network for the VM test: enough authorities and relays to carry onion services
# (chutney's hs-v3-arti without its own test clients).
parent = Node()
nodes = []
nodes += parent.specialize(tag="a", authority=1, relay=1).getN(4)

# Let authorities bootstrap before bringing up more.
parent.launch_phase += 1

# 5+ authorities/relays/exits are needed to build onion service circuits.
nodes += parent.specialize(tag="r", relay=1, exit=1).getN(5)

ConfigureNodes(nodes)
