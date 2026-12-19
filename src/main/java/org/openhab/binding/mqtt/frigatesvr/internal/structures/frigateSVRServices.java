/*
 * Copyright (c) 2010-2026 Contributors to the openHAB project
 *
 * See the NOTICE file(s) distributed with this work for additional
 * information.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0
 *
 * SPDX-License-Identifier: EPL-2.0
 */

package org.openhab.binding.mqtt.frigatesvr.internal.structures;

import org.eclipse.jdt.annotation.NonNullByDefault;
import org.eclipse.jdt.annotation.Nullable;
import org.openhab.core.net.NetworkAddressService;
import org.osgi.framework.BundleContext;
import org.osgi.service.cm.ConfigurationAdmin;

/**
 * The {@link mqtt.frigateSVRServices} contains service objects passed down through the handler factory
 *
 * @author J Gow - Initial contribution
 */

@NonNullByDefault
public class frigateSVRServices {
    public final @Nullable BundleContext bundleContext;
    public final ConfigurationAdmin cfgAdmin;
    public final NetworkAddressService addressService;

    public frigateSVRServices(@Nullable BundleContext bundleContext, ConfigurationAdmin cfgAdmin,
            NetworkAddressService addressService) {
        this.bundleContext = bundleContext;
        this.cfgAdmin = cfgAdmin;
        this.addressService = addressService;
    }
}
