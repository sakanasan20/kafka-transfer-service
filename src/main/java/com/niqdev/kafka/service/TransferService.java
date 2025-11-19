package com.niqdev.kafka.service;

import com.niqdev.kafka.model.TransferRestModel;

public interface TransferService {

	boolean transfer(TransferRestModel transferRestModel);

}
