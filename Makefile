JAVAC ?= javac
JAVA ?= java
CONFIG ?= config/smoke.cfg
HEAP ?= 4g
SOURCES := $(shell find src -name '*.java')
CP := classes:lib/*
.PHONY: run compile clean
compile: classes/.compiled
classes/.compiled: $(SOURCES)
	mkdir -p classes
	$(JAVAC) -cp lib/jep-2.4.2.jar -d classes $(SOURCES)
	touch $@
run: compile
	$(JAVA) -Xmx$(HEAP) -cp '$(CP)' peersim.Simulator $(CONFIG) $(OVERRIDES)
clean:
	rm -rf classes
