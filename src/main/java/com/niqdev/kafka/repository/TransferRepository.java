package com.niqdev.kafka.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.niqdev.kafka.entity.TransferEntity;

public interface TransferRepository extends JpaRepository<TransferEntity, String> {

}
