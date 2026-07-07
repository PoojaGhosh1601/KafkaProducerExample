package com.pooja.kafka.customSerializer;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class Order {
    private String customerName;
    private String product;
    private int quantity;
}
